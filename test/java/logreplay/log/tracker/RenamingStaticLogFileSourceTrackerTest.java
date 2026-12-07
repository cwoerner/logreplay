package logreplay.log.tracker;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.io.Reader;
import java.io.StringReader;
import java.util.UUID;


import logreplay.log.parser.haproxy.HAProxyLogParser;
import logreplay.log.source.LogFileSource;
import logreplay.log.source.StaticLogFileSource;
import logreplay.log.tracker.RenamingStaticLogFileSourceTracker;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

public class RenamingStaticLogFileSourceTrackerTest {

	private RenamingStaticLogFileSourceTracker tracker;
	@BeforeEach
	void setUp() throws Exception {
		tracker = new RenamingStaticLogFileSourceTracker();
	}

	@Test
	public void testTrackProcessedNonStaticLogFileSourceReturnsFalse() throws InterruptedException { 
		assertFalse(tracker.trackProcessed(new LogFileSource(UUID.randomUUID().toString(), new HAProxyLogParser()) { 
			public Reader getReader() { 
				return new StringReader("");
			}
		}));
	}
	
	@Test
	public void testTrackProcessed() throws Exception { 
		File tmp = File.createTempFile("unittest", ".txt");
		String expectedStatus = "renamed log file '" + tmp.getCanonicalPath() + "' -> '" + tmp.getCanonicalPath() + ".replayed";
		tmp.deleteOnExit();
		assertTrue(tracker.trackProcessed(new StaticLogFileSource(tmp, new HAProxyLogParser())));
		assertFalse(tmp.exists());
		assertTrue(tracker.getTrackingStatus().startsWith(expectedStatus), tracker.getTrackingStatus());
	}
	
	@Test
	public void testMakeTargetFileForRename() throws Exception { 
		File newFileName = tracker.makeTargetFileForRename(new File("test"));
		assertTrue(newFileName.getName().startsWith("test.replayed."));
	}
}
