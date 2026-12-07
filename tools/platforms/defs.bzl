"""Helpers for locating the vendored JNI libraries on the target platform."""

_NO_MATCH = "Prebuilt JNI libraries are only vendored for linux x86_64, linux x86 and macOS."

def native_library_path_jvm_flags(package):
    """Returns jvm_flags putting `package`'s JNI library dir on java.library.path.

    The path is anchored at $JAVA_RUNFILES (set by the java_binary/java_test
    launcher, which expands jvm_flags in its shell script), so it does not depend
    on the working directory. Expects the package to vendor its libraries under
    native/{linux-x86_64,linux-x86,darwin} in the main repository.
    """
    flag = "-Djava.library.path=$${JAVA_RUNFILES}/_main/" + package + "/native/"
    return select(
        {
            "//tools/platforms:linux_x86_64": [flag + "linux-x86_64"],
            "//tools/platforms:linux_x86_32": [flag + "linux-x86"],
            "//tools/platforms:macos": [flag + "darwin"],
        },
        no_match_error = _NO_MATCH,
    )

def native_library(name, **kwargs):
    """Defines a filegroup `name` holding the JNI library for the target platform."""
    native.filegroup(
        name = name,
        srcs = select(
            {
                "//tools/platforms:linux_x86_64": native.glob(["native/linux-x86_64/*"]),
                "//tools/platforms:linux_x86_32": native.glob(["native/linux-x86/*"]),
                "//tools/platforms:macos": native.glob(["native/darwin/*"]),
            },
            no_match_error = _NO_MATCH,
        ),
        **kwargs
    )
