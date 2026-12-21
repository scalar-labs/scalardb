#!/usr/bin/env groovy

// This script generates a test matrix for the integration tests based on the environment variables
// It outputs:
// 1. A JSON file with the full expanded test configuration (written to a file)
// 2. A minimal JSON matrix with just labels for GitHub Actions (printed to stdout)

import groovy.yaml.YamlSlurper
import groovy.json.JsonBuilder
import groovy.transform.SourceURI

validateEnvironmentVariables()

// Load the tests organized by category from YAML file
@SourceURI
URI scriptBasePath
def testsByCategory = new YamlSlurper().parse(new File(scriptBasePath.resolve("tests-config.yaml")))

validateConfig(testsByCategory)

// test_sources paths are relative to the repository root
def repositoryRoot = new File(scriptBasePath.resolve(".."))
testsByCategory.each { category, tests ->
    tests.findAll { it.test_sources }.each { test ->
        def testClasses = findTestClasses(test, repositoryRoot)
        resolveRemainingTests(test, testClasses)
        validateTestGroupsCoverage(test, testClasses)
    }
}

def expandedTestsConfig = expandTests(testsByCategory)
validateBasicLabels(expandedTestsConfig)
// Written before the selection, so that a dispatch with an invalid TESTS value still shows the valid ones
writeSummary([selectionSummary(), validTestsSummary(expandedTestsConfig)])

expandedTestsConfig = selectTests(expandedTestsConfig)
expandedTestsConfig = filterByFlavor(expandedTestsConfig)

// Output the full expanded test configuration as JSON to a file
// This file will be shared with integration test jobs as a build artifact. This is necessary because
// Github does not allow outputting passwords (contained in setup and run attribute) in the matrix
// directly because they are flagged as sensitive data
def expandedTestsConfigFilePath = System.getenv('EXPANDED_TESTS_CONFIG_FILE');
def fullConfigJson = new JsonBuilder(expandedTestsConfig)
new File(expandedTestsConfigFilePath).text = fullConfigJson.toPrettyString()

// Output a minimal JSON matrix with just labels, display_name and group_commit_enabled for GitHub Actions
def minimalMatrix = expandedTestsConfig.collect { test ->
    [
            label               : test.label,
            display_name        : test.display_name,
            group_commit_enabled: test.group_commit_enabled,
            runner              : test.runner ?: 'ubuntu-latest'
    ]
}
def jsonBuilder = new JsonBuilder([include: minimalMatrix])
println(jsonBuilder.toString())

// Utility methods declaration

// Validate that all required environment variables are set
static def validateEnvironmentVariables() {
    def requiredEnvVars = ['TESTS', 'FLAVOR', 'EXPANDED_TESTS_CONFIG_FILE']

    def missingVars = requiredEnvVars.findAll { System.getenv(it) == null }

    if (!missingVars.isEmpty()) {
        failWith("Required environment variables not set: ${missingVars.join(', ')}")
    }
}

// Validate the entries of tests-config.yaml before they are expanded
static def validateConfig(testsByCategory) {
    testsByCategory.each { category, tests ->
        if (category != category.toLowerCase()) {
            failWith("Category '${category}' in tests-config.yaml is not lowercase.\n" +
                    "  TESTS tokens are lowercased before matching, so the category could never be selected.")
        }
        tests.each { test ->
            if (!test.storage) {
                failWith("Missing 'storage' key for an entry in category '${category}' in tests-config.yaml.\n" +
                        "  'storage' is required: the test label is derived from it.")
            }
            if (test.storage != test.storage.toLowerCase()) {
                failWith("Storage '${test.storage}' in tests-config.yaml is not lowercase.\n" +
                        "  TESTS tokens are lowercased before matching, so the storage could never be selected.")
            }
            // TESTS resolves a token as a storage before a category, so such a storage would hide the category
            if (test.storage != category && testsByCategory.containsKey(test.storage)) {
                failWith("Storage '${test.storage}' in category '${category}' has the name of another category in tests-config.yaml.\n" +
                        "  Rename the storage.")
            }
            def unquotedVersions = (test.versions ?: []).findAll { !(it instanceof String) }
            if (!unquotedVersions.isEmpty()) {
                failWith("Unquoted version(s) ${unquotedVersions.join(', ')} for storage '${test.storage}' in tests-config.yaml.\n" +
                        "  Quote every version, otherwise YAML may parse '1.10' as the number 1.1.")
            }
        }
    }

    def duplicateStorages = testsByCategory.values().flatten().countBy { it.storage }.findAll { storage, count -> count > 1 }
    if (!duplicateStorages.isEmpty()) {
        failWith("Duplicate storage(s) in tests-config.yaml: ${duplicateStorages.keySet().sort().join(', ')}.\n" +
                "  'storage' must be unique across the whole file. List all versions of a storage in one entry.")
    }
}

// Expand tests by versions, and then by test groups or flavors
def static expandTests(testsByCategory) {
    def expandedTests = []

    testsByCategory.each { category, tests ->
        tests.each { test ->
            test["test_category"] = category

            def flavor = test.flavor ?: 'all'
            requireKnownFlavor(flavor, "for storage '${test.storage}' in tests-config.yaml")

            // Get list of test variants (expanded by version if applicable)
            def testVariants = []
            if (test.versions) {
                test.versions.each { version ->
                    def testVariant = new LinkedHashMap(test)
                    testVariant.remove("versions")
                    // Replace %VERSION% placeholder with the actual version in string properties
                    testVariant.each { key, value ->
                        if (value instanceof String) {
                            testVariant[key] = value.replace('%VERSION%', version)
                        }
                    }
                    testVariant["label"] = "${test.storage}_${version}".toString()
                    testVariant["version"] = version
                    testVariants.add(testVariant)
                }
            } else {
                def testVariant = new LinkedHashMap(test)
                testVariant["label"] = test.storage
                testVariants.add(testVariant)
            }

            // Expand each variant by test group, or by flavor
            testVariants.each { variant ->
                if (variant.test_groups) {
                    expandedTests.addAll(expandTestGroups(variant))
                    return
                }

                def baseVariant = new LinkedHashMap(variant)
                baseVariant.remove("flavor")

                if (flavor != 'group-commit') {
                    def testWithoutGroupCommit = new LinkedHashMap(baseVariant)
                    testWithoutGroupCommit["group_commit_enabled"] = 'false'
                    expandedTests.add(testWithoutGroupCommit)
                }
                if (flavor != 'normal') {
                    def testWithGroupCommit = new LinkedHashMap(baseVariant)
                    testWithGroupCommit["group_commit_enabled"] = 'true'
                    expandedTests.add(testWithGroupCommit)
                }
            }
        }
    }

    // ci.yaml looks up a test by its (label, group_commit_enabled) pair, so the pair must be unique
    def duplicates = expandedTests.groupBy { [it.label, it.group_commit_enabled] }.findAll { key, rows -> rows.size() > 1 }
    if (!duplicates.isEmpty()) {
        failWith("Duplicate test label(s) in tests-config.yaml: " +
                "${duplicates.keySet().collect { it[0] }.unique().sort().join(', ')}.\n" +
                "  Check for a repeated version, or a storage named like another storage's '<storage>_<version>' label.")
    }

    return expandedTests
}

// Expand a test with test groups into one test per group, each running only the group's test classes
def static expandTestGroups(test) {
    if (test.containsKey("flavor")) {
        failWith("Test '${test.label}': test_groups cannot be combined with flavor")
    }

    return test.test_groups.collect { group ->
        if (group.remaining_tests && !test.test_sources) {
            failWith("Test '${test.label}', group '${group.label}': remaining_tests requires test_sources")
        }
        def missingFields = ["label", "name", "group_commit_enabled", "tests"].findAll {
            group[it] == null || (it == "tests" && group.tests.isEmpty())
        }
        if (!missingFields.isEmpty()) {
            failWith("Test '${test.label}', group '${group.label}': missing ${missingFields.join(', ')}")
        }

        def groupTest = new LinkedHashMap(test)
        groupTest.remove("test_groups")
        groupTest.remove("test_sources")
        groupTest["label"] = "${test.label}_${group.label}".toString()
        groupTest["display_name"] = "${test.display_name} (${group.name})".toString()
        groupTest["run"] = test.run.trim() + group.tests.collect { " --tests ${it}" }.join()
        groupTest["group_commit_enabled"] = group.group_commit_enabled.toString()
        groupTest["report_group"] = test.label
        return groupTest
    }
}

// List the test classes in test_sources
def static findTestClasses(test, File repositoryRoot) {
    return test.test_sources.collectMany { source ->
        def dir = new File(repositoryRoot, source)
        if (!dir.isDirectory()) {
            failWith("Storage '${test.storage}': test source '${source}' is not a directory")
        }
        dir.listFiles().findAll { it.name.endsWith(".java") && isTestClass(it) }
                .collect { it.name - ".java" }
    } as Set
}

// Give a group with remaining_tests the test classes that the other groups with the same group
// commit setting don't list. A group commit group gets only the ConsensusCommit test classes, which
// are the ones the group commit jobs of tests without test groups run
def static resolveRemainingTests(test, Set testClasses) {
    test.test_groups.groupBy { it.group_commit_enabled.toString() == 'true' }.each { groupCommitEnabled, groups ->
        def remainingGroups = groups.findAll { it.remaining_tests }
        if (remainingGroups.isEmpty()) {
            return
        }
        def flavor = groupCommitEnabled ? "with group commit" : "without group commit"
        if (remainingGroups.size() > 1) {
            failWith("Storage '${test.storage}': more than one test group ${flavor} has remaining_tests: ${remainingGroups*.label.join(', ')}")
        }
        def remainingGroup = remainingGroups[0]
        if (remainingGroup.tests != null) {
            failWith("Storage '${test.storage}', group '${remainingGroup.label}' ${flavor}: remaining_tests cannot be combined with tests")
        }
        def candidates = groupCommitEnabled ? testClasses.findAll { it.startsWith("ConsensusCommit") } : testClasses
        def listed = groups.collectMany { it.tests ?: [] }
        def remaining = (candidates - listed).sort()
        // A group without tests would run the whole test task
        if (remaining.isEmpty()) {
            failWith("Storage '${test.storage}', group '${remainingGroup.label}' ${flavor}: no test class remains for remaining_tests")
        }
        remainingGroup.tests = remaining
    }
}

// Check that the test groups run every test class in test_sources, and that
// the group commit groups run every ConsensusCommit test class, which the group commit jobs of
// tests without test groups select with the **.ConsensusCommit** filter. Also check that no test
// class is listed more than once for the same group commit setting
def static validateTestGroupsCoverage(test, Set testClasses) {
    def (groupCommitGroups, defaultGroups) = test.test_groups.split { it.group_commit_enabled.toString() == 'true' }
    def defaultClasses = defaultGroups.collectMany { it.tests ?: [] } as Set
    def groupCommitClasses = groupCommitGroups.collectMany { it.tests ?: [] } as Set
    def errors = []
    def unlisted = testClasses - defaultClasses
    if (unlisted) {
        errors.add("test classes missing from the test groups without group commit: ${unlisted.sort().join(', ')}")
    }
    def unknown = (defaultClasses + groupCommitClasses) - testClasses
    if (unknown) {
        errors.add("test_groups list classes that are not in test_sources: ${unknown.sort().join(', ')}")
    }
    def groupCommitUnlisted = testClasses.findAll { it.startsWith("ConsensusCommit") } - groupCommitClasses
    if (groupCommitUnlisted) {
        errors.add("ConsensusCommit test classes missing from the group commit test groups: ${groupCommitUnlisted.sort().join(', ')}")
    }
    [["without group commit", defaultGroups], ["with group commit", groupCommitGroups]].each { flavor, groups ->
        def duplicated = groups.collectMany { it.tests ?: [] }.countBy { it }.findAll { it.value > 1 }.keySet()
        if (duplicated) {
            errors.add("test classes listed more than once in the test groups ${flavor}: ${duplicated.sort().join(', ')}")
        }
    }
    if (errors) {
        failWith("Storage '${test.storage}': ${errors.join('. ')}")
    }
}

// Test class names contain "Test", while helper class names end with "Utils", such as JdbcTestUtils,
// or have no "Test", such as JdbcEnv. Matching names rather than test annotations catches test
// classes that only inherit their test methods.
def static isTestClass(File javaFile) {
    def className = javaFile.name - ".java"
    if (!className.contains("Test") || className.endsWith("Utils")) {
        return false
    }
    return !(javaFile.text =~ /\babstract\s+(?:\w+\s+)*class\s+${className}\b/)
}

// The basic set is the cheapest meaningful coverage: PostgreSQL 17 and DynamoDB are the fastest
// RDBMS and NoSQL tests respectively, and multi-storage covers a feature neither exercises.
// These are fixed labels, so a new entry in the 'dynamo' or 'multi-storage' category does not join the set.
static List<String> basicLabels() { ['postgresql_17', 'dynamo', 'multi-storage'] }

static def validateBasicLabels(expandedTests) {
    def missingBasic = basicLabels().findAll { label -> !expandedTests.any { it.label == label } }
    if (!missingBasic.isEmpty()) {
        failWith("The 'basic' set refers to labels that no longer exist in tests-config.yaml: " +
                "${missingBasic.join(', ')}.\n  Update basicLabels() in generate-test-matrix.groovy.")
    }
}

static String selectionSummary() {
    def source = System.getenv('GITHUB_EVENT_NAME') == 'pull_request' ? 'from the files changed in this PR' : 'from the workflow input'
    return ["### Integration test selection", "",
            "**TESTS** `${System.getenv('TESTS')}` (${source}) · **FLAVOR** `${System.getenv('FLAVOR')}`", "",
            "To rerun a subset, dispatch the CI workflow with a `TESTS` value listed below."].join('\n')
}

static String validTestsSummary(expandedTests) {
    def rows = expandedTests.groupBy { it.test_category }.collectMany { category, tests ->
        tests.groupBy { it.storage }.collect { storage, variants ->
            def versions = variants*.version.findAll().unique().collect { "`${it}`" }.join(', ')
            "| `${category}` | `${storage}` | ${versions} |"
        }
    }
    def basicTokens = basicLabels().collect { label ->
        def test = expandedTests.find { it.label == label }
        test.version ? "${test.storage}:${test.version}" : test.storage
    }
    return ["### Valid TESTS values", "",
            "`all`, `basic` (${basicTokens.join(', ')}), a category, a storage, or `<storage>:<version>`. Comma-separated.", "",
            "| Category | Storage | Versions |", "| --- | --- | --- |", *rows].join('\n')
}

static def writeSummary(List<String> sections) {
    def path = System.getenv('GITHUB_STEP_SUMMARY')
    if (path) {
        new File(path) << sections.join('\n\n') + '\n'
    }
}

// Keep in sync with the FLAVOR choice options in .github/workflows/ci.yaml
static List<String> flavors() { ['all', 'group-commit', 'normal'] }

static def requireKnownFlavor(String flavor, String where) {
    if (!(flavor in flavors())) {
        failWith("Unknown flavor '${flavor}' ${where}.\nValid flavors: ${flavors().join(', ')}")
    }
}

static def failWith(String message) {
    System.err.println("Error: ${message}")
    System.exit(1)
}

static def failUnknownValue(String value, Set storages, Set categories) {
    def valid = (['all', 'basic'] + categories.toList() + storages.toList()).unique().sort()
    failWith("Unknown value '${value}' in the TESTS input.\n" +
            "Valid values: ${valid.join(', ')}\n" +
            "  (append ':<version>' to a storage to select one version)")
}

// Resolve the TESTS input into the list of tests to run.
static def selectTests(expandedTests) {
    def tokens = (System.getenv('TESTS') ?: '')
            .split(',')
            .collect { it.trim().toLowerCase() }
            .findAll { it }

    // GitHub applies the 'all' default only when the input is omitted, not when it is submitted empty
    if (tokens.isEmpty()) {
        failWith("TESTS is empty. Use 'all' to run everything.")
    }
    def storages = expandedTests.collect { it.storage }.toSet()
    def categories = expandedTests.collect { it.test_category }.toSet()
    def versionsByStorage = expandedTests.groupBy { it.storage }
            .collectEntries { storage, tests -> [(storage): tests.collect { it.version }.findAll().toSet()] }

    def labelsToKeep = [] as Set

    tokens.each { token ->
        if (token == 'all') {
            labelsToKeep.addAll(expandedTests*.label)
            return
        }
        if (token == 'basic') {
            labelsToKeep.addAll(basicLabels())
            return
        }

        if (token.contains(':')) {
            def parts = token.split(':', 2)
            def storage = parts[0]
            def version = parts[1]

            if (!storages.contains(storage)) {
                if (categories.contains(storage)) {
                    failWith("'${storage}' is a category and has no versions, so '${token}' is invalid.\n" +
                            "  Use '${storage}', or a storage such as 'mysql:8.0'.")
                }
                failUnknownValue(storage, storages, categories)
            }

            def storageVersions = versionsByStorage[storage]
            if (storageVersions.isEmpty()) {
                failWith("Storage '${storage}' has no versions, so '${token}' is invalid.\n" +
                        "  Use '${storage}'.")
            }

            if (!storageVersions.contains(version)) {
                failWith("Storage '${storage}' has no version '${version}' in the TESTS input.\n" +
                        "Valid versions for '${storage}': ${storageVersions.sort().join(', ')}")
            }
            labelsToKeep.addAll(expandedTests.findAll { it.storage == storage && it.version == version }*.label)
            return
        }

        if (storages.contains(token)) {
            labelsToKeep.addAll(expandedTests.findAll { it.storage == token }*.label)
            return
        }
        if (categories.contains(token)) {
            labelsToKeep.addAll(expandedTests.findAll { it.test_category == token }*.label)
            return
        }
        failUnknownValue(token, storages, categories)
    }

    return expandedTests.findAll { labelsToKeep.contains(it.label) }
}

// Narrow the selection to a single test flavor
static def filterByFlavor(selectedTests) {
    def flavor = System.getenv('FLAVOR').trim().toLowerCase()
    requireKnownFlavor(flavor, "in the FLAVOR input")

    if (flavor == 'all') {
        return selectedTests
    }

    def wantedGroupCommit = (flavor == 'group-commit') ? 'true' : 'false'
    def filtered = selectedTests.findAll { it.group_commit_enabled == wantedGroupCommit }

    if (filtered.isEmpty()) {
        def labels = selectedTests.collect { it.label }.unique().sort()
        failWith("The selection matched ${labels.size()} test(s), but none of them has a " +
                "${flavor} variant,\n  so FLAVOR='${flavor}' leaves nothing to run.\n" +
                "  Matched tests: ${labels.join(', ')}")
    }

    return filtered
}
