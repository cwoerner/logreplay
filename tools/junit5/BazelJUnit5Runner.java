package logreplay.testing.junit5;

import static org.junit.platform.engine.discovery.DiscoverySelectors.selectClass;
import static org.junit.platform.launcher.EngineFilter.includeEngines;
import static org.junit.platform.launcher.MethodFilter.includeMethodNamePatterns;
import static org.junit.platform.launcher.core.LauncherDiscoveryRequestBuilder.request;

import java.io.IOException;
import java.io.PrintWriter;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.util.regex.Pattern;

import org.junit.platform.launcher.Launcher;
import org.junit.platform.launcher.core.LauncherDiscoveryRequestBuilder;
import org.junit.platform.launcher.core.LauncherFactory;
import org.junit.platform.launcher.listeners.SummaryGeneratingListener;
import org.junit.platform.launcher.listeners.TestExecutionSummary;
import org.junit.platform.reporting.legacy.xml.LegacyXmlReportGeneratingListener;

/**
 * Runs one JUnit 5 (Jupiter) test class as a Bazel test, in place of Bazel's
 * JUnit 4 runner:
 * <ul>
 * <li>exits non-zero if any test fails, or if the class has no tests (which
 * usually means a missing {@code @Test});</li>
 * <li>applies {@code bazel test --test_filter=<regex>} to the test methods'
 * names ({@code TESTBRIDGE_TEST_ONLY});</li>
 * <li>writes a JUnit XML report to {@code XML_OUTPUT_FILE}.</li>
 * </ul>
 * Usage: {@code BazelJUnit5Runner <fully.qualified.TestClass>}
 */
public final class BazelJUnit5Runner {

	private BazelJUnit5Runner() {
	}

	public static void main(String[] args) throws IOException {
		if (args.length != 1) {
			System.err.println("usage: BazelJUnit5Runner <test class>");
			System.exit(2);
		}
		String testClass = args[0];

		LauncherDiscoveryRequestBuilder request = request()
				.selectors(selectClass(testClass))
				.filters(includeEngines("junit-jupiter"));
		String filter = System.getenv("TESTBRIDGE_TEST_ONLY");
		if (filter != null && !filter.isEmpty()) {
			// Matched against "<class>#<method>(<parameter types>)".
			request.filters(includeMethodNamePatterns(".*(" + filter + ").*"));
		}

		SummaryGeneratingListener summary = new SummaryGeneratingListener();
		PrintWriter out = new PrintWriter(System.out, true);
		String xmlOutputFile = System.getenv("XML_OUTPUT_FILE");
		Path reportsDir = null;

		Launcher launcher = LauncherFactory.create();
		if (xmlOutputFile != null) {
			reportsDir = Files.createTempDirectory(tempRoot(), "junit-reports");
			launcher.execute(request.build(), summary, new LegacyXmlReportGeneratingListener(reportsDir, out));
			moveReport(reportsDir, Paths.get(xmlOutputFile));
		} else {
			launcher.execute(request.build(), summary);
		}

		TestExecutionSummary result = summary.getSummary();
		result.printTo(out);
		result.printFailuresTo(out, 25);

		boolean passed = result.getTotalFailureCount() == 0 && result.getTestsFoundCount() > 0;
		if (result.getTestsFoundCount() == 0) {
			out.println("No tests found in " + testClass
					+ (filter == null || filter.isEmpty() ? "" : " matching --test_filter=" + filter));
		}
		out.flush();
		// Exit explicitly so stray non-daemon threads can't keep the test alive.
		System.exit(passed ? 0 : 1);
	}

	private static Path tempRoot() {
		String tmp = System.getenv("TEST_TMPDIR");
		return Paths.get(tmp != null ? tmp : System.getProperty("java.io.tmpdir"));
	}

	/** The legacy listener writes one TEST-junit-jupiter.xml; Bazel wants it at XML_OUTPUT_FILE. */
	private static void moveReport(Path reportsDir, Path target) throws IOException {
		Pattern report = Pattern.compile("TEST-.*\\.xml");
		try (DirectoryStream<Path> files = Files.newDirectoryStream(reportsDir)) {
			for (Path file : files) {
				if (report.matcher(file.getFileName().toString()).matches()) {
					Files.move(file, target, StandardCopyOption.REPLACE_EXISTING);
					return;
				}
			}
		}
	}
}
