"""junit_test: a java_test that runs a JUnit Jupiter (JUnit 6) test class.

Bazel's built-in test runner only understands JUnit 3/4, so this runs the test
class with //tools/junit:runner, a small JUnit Platform launcher that honours
Bazel's test protocol (exit status, --test_filter, test.xml).
"""

load("@rules_java//java:java_test.bzl", "java_test")

def junit_test(name, test_class, deps = [], runtime_deps = [], **kwargs):
    java_test(
        name = name,
        main_class = "logreplay.testing.junit.BazelJUnitRunner",
        use_testrunner = False,
        args = [test_class],
        deps = deps + ["@logreplay_maven//:org_junit_jupiter_junit_jupiter_api"],
        runtime_deps = runtime_deps + ["//tools/junit:runner"],
        **kwargs
    )
