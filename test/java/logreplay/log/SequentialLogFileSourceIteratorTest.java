package logreplay.log;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;

import logreplay.log.SequentialLogFileSourceIterator;
import logreplay.log.SequentialLogFileSourceIterator.SequentialLogFileListener;
import logreplay.log.parser.haproxy.HAProxyLogParser;
import logreplay.log.source.LogFileSource;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;


public class SequentialLogFileSourceIteratorTest {
	private static final String prefix = "clickstream_log_";
	private static final String suffix1 = "00000";
	private static final String suffix2 = "00001";

	private String dir;

	private TestFileGenerator t = null;
	private NewFileGenerator t2 = null;
	
	@BeforeEach
	void setUp() throws Exception {
		/*
		 * Use a fresh, empty directory per test so that files left behind by other
		 * tests (or other processes using java.io.tmpdir) can't leak in.  Leftover
		 * files would otherwise skew counts and suppress inotify CREATE events.
		 */
		File tmpDir = File.createTempFile("seqlogiter", "");
		tmpDir.delete();
		if (!tmpDir.mkdir()) {
			throw new IOException("unable to create temp dir " + tmpDir);
		}
		dir = tmpDir.getCanonicalPath();
		t = new TestFileGenerator();
		t2 = new NewFileGenerator();
	}


	@AfterEach
	void tearDown() throws Exception {
		if (null != t) t.deleteAllFiles();
		if (null != t2) t2.deleteAllFiles();
		File tmpDir = new File(dir);
		File[] files = tmpDir.listFiles();
		if (null != files) {
			for (File f : files) {
				f.delete();
			}
		}
		tmpDir.delete();
	}
	
	
	@Test
	public void testNextWithLiveWatcher() throws Exception {

		// create the test file first; it needs to be in place before we set up the iterator to wait for the 2nd file

		t.start();
		t.join();
		SequentialLogFileSourceIterator it = new SequentialLogFileSourceIterator(dir, new HAProxyLogParser());
			
		// now we can create the new file, which will trigger use of the test file

		try {
			t2.start();

			// don't block forever in next() if the watcher never fires. Linux delivers
			// inotify events at once; macOS's WatchService polls about every 10 seconds.
			long deadline = System.currentTimeMillis() + 30000;
			while (it.size() == 0 && System.currentTimeMillis() < deadline) {
				Thread.sleep(50);
			}
			assertTrue(it.size() > 0, "timed out waiting for file watcher to enqueue a source");

			assertTrue(it.hasNext());
			LogFileSource name = it.next();
			assertEquals(new File(new File(dir), prefix + suffix1).getCanonicalPath(), name.getId());
		} finally {
			t2.join();
			it.shutdown();
		}
	}
	
	@Test
	public void testIsLogfileReplayable() { 
		assertTrue(SequentialLogFileSourceIterator.isFileReplayable("clickstream_log_12345"));
		
		assertFalse(SequentialLogFileSourceIterator.isFileReplayable("clickstream_log_12345x"));
		assertFalse(SequentialLogFileSourceIterator.isFileReplayable("clickstream_log_x12345"));
		assertFalse(SequentialLogFileSourceIterator.isFileReplayable("clickstream_logx_12345"));
		assertFalse(SequentialLogFileSourceIterator.isFileReplayable("xclickstream_log_12345"));
		assertFalse(SequentialLogFileSourceIterator.isFileReplayable("clickstream_log_123456"));
		assertFalse(SequentialLogFileSourceIterator.isFileReplayable("clickstream_log_1234"));
		assertFalse(SequentialLogFileSourceIterator.isFileReplayable("clickstream_log_current"));
		assertFalse(SequentialLogFileSourceIterator.isFileReplayable("clickstream_log12345"));
		assertFalse(SequentialLogFileSourceIterator.isFileReplayable("clickstreamlog12345"));
		assertFalse(SequentialLogFileSourceIterator.isFileReplayable("12345"));
		assertFalse(SequentialLogFileSourceIterator.isFileReplayable("clickstream_log_"));
		assertFalse(SequentialLogFileSourceIterator.isFileReplayable("CLICKSTREAM_LOG_12345"));
	}
	
	@Test
	public void testInitializeWithExistingSources() throws Exception { 

		SequentialLogFileSourceIterator testIter = new SequentialLogFileSourceIterator(dir, new HAProxyLogParser(), true) {
			/**
			 * Avoid setting up any monitoring threads
			 */
			@Override
			protected void monitor(String srcDir, Set<String> exclusionSet) {
				assertEquals(srcDir, dir);
			}
		};
		
		File file3 = createTempFile(dir, "clickstream_log_00003");
		File file2 = createTempFile(dir, "clickstream_log_00002");
		File file1 = createTempFile(dir, "clickstream_log_00001");
		
		testIter.initializeWithExistingSources(dir);
		
		assertEquals(3, testIter.size());
		LogFileSource sources[] = testIter.toArray();
		
		// files should be sorted lexically
		assertEquals(file1.getCanonicalPath(), sources[0].getId());
		assertEquals(file2.getCanonicalPath(), sources[1].getId());
		assertEquals(file3.getCanonicalPath(), sources[2].getId());
	}
	
	@Test
	public void testSequentialLogFileListenerFileCreatedHandlerLoadsFiles() throws IOException { 

		BlockingQueue<LogFileSource> sources = new LinkedBlockingQueue<LogFileSource>();
		SequentialLogFileListener listener = new SequentialLogFileListener(sources, new HAProxyLogParser());
		
		// create the initial 'previous' one matching (clickstream_log_12345 - 1)
		File initialFile = createTempFile(dir, "clickstream_log_12344");
		
		List<String> logFileCreationEvents = new ArrayList<String>();
		logFileCreationEvents.add("clickstream_log_12345");
		logFileCreationEvents.add("clickstream_log_12346");
		logFileCreationEvents.add("clickstream_log_12347");
		logFileCreationEvents.add("clickstream_log_12348");
		logFileCreationEvents.add("clickstream_log_12349");
		
		for (String name : logFileCreationEvents) { 
			// create the file so that the listener can verify that it exists
			File newFile = createTempFile(dir, name);
			// listener will try to load newFile.suffix - 1 (ie. for 12345 it will try to load 12344)
			listener.fileCreated(newFile.getParent(), newFile.getName());
		}

		/*
		 * Check that the specific items we expect to be loaded were loaded
		 */
		
		Set<String> expectedLoadedFiles = new HashSet<String>();
		expectedLoadedFiles.add(initialFile.getName());
		// we expect all but the last (largest sequence) one to be loaded
		expectedLoadedFiles.addAll(logFileCreationEvents);
		expectedLoadedFiles.remove(logFileCreationEvents.get(logFileCreationEvents.size() - 1));
		
		assertEquals(expectedLoadedFiles.size(), sources.size(), "files 12344 - 12348 loaded ok");
		
		Iterator<LogFileSource> it = sources.iterator();
		while (it.hasNext()) { 
			LogFileSource source = it.next();
			String name = new File(source.getId()).getName();
			assertTrue(expectedLoadedFiles.contains(name), "failed to load filename " + name);
			expectedLoadedFiles.remove(name);
		}
	}

	private File createTempFile(String tmpDir, String fileName) throws IOException { 
		File tmpFile = new File(tmpDir, fileName);
		if (tmpFile.exists()) { 
			tmpFile.delete();
		}
		tmpFile.createNewFile();
		tmpFile.deleteOnExit();
		return tmpFile;
	}
	
	
	
	private class FileGeneratorThread extends Thread { 
		protected List<File> files = new ArrayList<File>();	
        public void deleteAllFiles() { 
        	for (File f : files) { 
        		if (f.exists()) { 
        			f.delete();
        		}
        	}
        }
	}
	
	private class NewFileGenerator extends FileGeneratorThread {	
        public void run() {
        	try {
        		Thread.sleep(1000);
       			File f = new File(new File(dir), prefix + suffix2); // yes, we know dir is the default for a tempfile, just being explicit.
       			f.createNewFile();
       			f.deleteOnExit();
       			files.add(f);
	        } catch(Exception e) {
        		fail("file creation failed");
        	}
        }
	}
	
	private class TestFileGenerator extends FileGeneratorThread {
        public void run()  {
        	try {
 	        	File f = new File(new File(dir), prefix + suffix1);  // yes, we know dir is the default for a tempfile, just being explicit.
 	        	f.createNewFile();
 	        	f.deleteOnExit();
 	        	files.add(f);
        	} catch(Exception e) {
        		fail("file creation failed");
        	}
        }
	}
}