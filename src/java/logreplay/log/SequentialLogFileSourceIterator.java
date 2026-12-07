package logreplay.log;

import java.io.File;
import java.io.IOException;
import java.nio.file.ClosedWatchServiceException;
import java.nio.file.FileSystems;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardWatchEventKinds;
import java.nio.file.WatchEvent;
import java.nio.file.WatchKey;
import java.nio.file.WatchService;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import logreplay.log.parser.LogFileSourceParser;
import logreplay.log.source.LogFileSource;
import logreplay.log.source.StaticLogFileSource;
import logreplay.log.tracker.RenamingStaticLogFileSourceTracker;

import org.apache.log4j.Logger;



public class SequentialLogFileSourceIterator extends LogFileSourceIterator {

	private static final Logger logger = Logger.getLogger(SequentialLogFileSourceIterator.class);	
	
	// \1 is prefix, \2 is sequence
	private static final Pattern LOG_FILE_PATTERN = Pattern.compile("^(clickstream_log_)(\\d{5})$");
	
	/**
	 * Handles file-creation events from the directory watcher: when log file N
	 * appears, log file N-1 is complete and is queued for replay.
	 */
	protected static class SequentialLogFileListener {

		private final BlockingQueue<LogFileSource> sourceQueue;
		private final LogFileSourceParser parser;
		private Set<String> exclusionSet = new HashSet<String>();

		public SequentialLogFileListener(BlockingQueue<LogFileSource> sourceQueue, LogFileSourceParser parser) {
			this.sourceQueue = sourceQueue;
			this.parser = parser;
		}
		
		public SequentialLogFileListener(BlockingQueue<LogFileSource> sourceQueue, LogFileSourceParser parser, Set<String> exclusionSet) {
			this.sourceQueue = sourceQueue;
			this.parser = parser;
			this.exclusionSet = exclusionSet;
		}
		
		protected File getPreviousSequentialLogFile(String rootPath, String prefix, int curSequenceNum) { 
			int prevSequenceNum = curSequenceNum - 1;
			String prevFileName = String.format("%s%05d", prefix, prevSequenceNum);
			return new File(rootPath, prevFileName);
		}
		
	    public void fileCreated(String rootPath, String name) {
			
			logger.info("handling file created event for fs obj '" + name + "'");
			
			try {
				
				if (exclusionSet.contains(new File(rootPath, name).getCanonicalPath())) {
					logger.info("File excluded: '" + name + "'");
					return;
				}

				
				Matcher matcher = LOG_FILE_PATTERN.matcher(name);
				if (matcher.matches()) {

					String prefix = matcher.group(1);
					String suffix = matcher.group(2);
					int sequence = Integer.parseInt(suffix);
						
					File logFile = getPreviousSequentialLogFile(rootPath, prefix, sequence);
					if (logFile.exists()) {
							
						logger.info("enqueueing log file source '" + logFile + "'");
						sourceQueue.put(new StaticLogFileSource(logFile, parser));
							
						int fileQueueDepth = sourceQueue.size();
						if (fileQueueDepth > 2) { 
							/* 
							 * queue depth will be 2 around boundary conditions where we 
							 * add a new file just as the previous file is being exhausted
							 */
							logger.warn("SequentialLogFileSourceIterator sources buffer is " + fileQueueDepth);
						}
					} else { 
						if (sequence == 0) { 
							logger.warn("ignoring initial sequence file until secondary file is created");
						} else { 
							logger.error("previous sequential logfile '" + logFile.getCanonicalPath() + "' does not exist");
						}
					}
				} else { 
					if (name.contains(RenamingStaticLogFileSourceTracker.SUFFIX + ".")) {
						// our own rename of a replayed file (WatchService reports renames-in as creates)
						logger.debug("ignoring replayed log file '" + name + "'");
					} else if (!name.equals("clickstream_log_current")) {
						logger.warn("log file '" + name + "' doesn't match pattern");
					}
				}
				
			} catch (Exception e) {	
				logger.error("error creating logFile source for file '" + name + "'", e);
			}
        }
    };

	
	
	private final LinkedBlockingQueue<LogFileSource> sources = new LinkedBlockingQueue<LogFileSource>();
	private final LogFileSourceParser parser;
	private final boolean useInitialFiles;
	private final Set<String> initialFiles = new HashSet<String>();
	private final String sourceDir;
	private WatchService watchService;
	private Thread watchThread;
	private boolean interrupted = false;
	
	/**
	 * throws RuntimeException if the directory watcher cannot be set up
	 */
	public SequentialLogFileSourceIterator(String sourceDir, LogFileSourceParser parser) {
		this(sourceDir, parser, false);
	}
	
	public SequentialLogFileSourceIterator(String sourceDir, LogFileSourceParser parser, boolean useInitialFiles) {
		this.sourceDir = sourceDir;
		this.parser = parser;
		this.useInitialFiles = useInitialFiles;
		initialize();
	}

	public Set<String> getInitialFiles() { 
		return initialFiles;
	}
	
	/**
	 * Whether there are any more sources.  Always returns true unless thread has been interrupted.
	 */
	@Override
	public synchronized boolean hasNext() {
		return !interrupted;
	}
	
	/**
	 * Take next source off the blocking queue.  If queue is empty, blocks until another file is ready.
	 * 
	 * @returns LogFileSource
	 */
	@Override
	public synchronized LogFileSource next() {
		LogFileSource source = null;
		try { 
			logger.info("retrieving next log file source");
			source = sources.take();
			logger.info("retrieved next log file source '" + source.getId() + "'. Size: " + size());
		} catch (InterruptedException ie) { 
			logger.error("thread interrupted while waiting on next log file source", ie);
			/*
			 *  reset interrupt status so that caller can handle.
			 *  Iterator api won't let us throw InterruptedException out of next() 
			 */
			Thread.currentThread().interrupt(); 
			interrupted = true;
		}

		return source;
	}
	
	public LogFileSource peek() { 
		return sources.peek();
	}
	

	public LogFileSource[] toArray() {
		return sources.toArray(new LogFileSource[] {});
	}
	
	/**
	 * Unsupported.
	 */
	@Override
	public void remove() {
		throw new UnsupportedOperationException();
	}
	
	/**
	 * Stops the directory watcher thread, if one was started.
	 */
	public synchronized void shutdown() {
		if (null == watchService) {
			return;
		}
		logger.info("shutting down directory watcher on '" + sourceDir + "'");
		try {
			watchService.close(); // unblocks the watcher thread's take()
		} catch (IOException e) {
			logger.error("failed to close directory watcher", e);
			throw new RuntimeException("failed to close directory watcher", e);
		} finally {
			watchService = null;
		}
		try {
			watchThread.join(5000);
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
		}
		logger.info("directory watcher stopped");
	}
		
	protected void initialize() { 
		try {
			if (useInitialFiles) {
				initialFiles.addAll(initializeWithExistingSources(sourceDir));
			}
			monitor(sourceDir, initialFiles);
		} catch (Throwable e) {
			throw (e instanceof RuntimeException) ? (RuntimeException)e : new RuntimeException(e);
		}
	}
	
	protected void put(LogFileSource lfs) {
		boolean putInterrupted = false;
		while (true) { 
			try { 
				this.sources.put(lfs);
				break;
			} catch (InterruptedException ie) { 
				logger.warn("thread interrupted during put", ie);
				/*
				 *  reset interrupt status so that caller can handle.
			 	*/
				putInterrupted = true;
			}
		}
		
		if (putInterrupted) { 
			interrupted = true;
			Thread.currentThread().interrupt(); 
		}
	}
	
	protected int size() { 
		return this.sources.size();
	}
	
	protected LogFileSourceParser getLogFileSourceParser() { 
		return this.parser;
	}
	
	protected boolean isUsingInitialFiles() { 
		return this.useInitialFiles;
	}

	protected static boolean isFileReplayable(String fileName) {
		Matcher matcher = LOG_FILE_PATTERN.matcher(fileName);
		return matcher.matches();
	}
	
	/**
	 * Initialize the sources queue with any already existing appropriate files in the sourceName directory
	 */
	protected synchronized Set<String> initializeWithExistingSources(String sourceDir) throws Exception {
		Set<String> exclusionSet = new HashSet<String>();
		try {
			File path = new File(sourceDir);
			File files[] = path.listFiles();
			
			/*
			 * Sort lexically to ensure sequential ordering of log files
			 */
			Arrays.sort(files, new Comparator<File>() {
				@Override
				public int compare(File arg0, File arg1) {
					return arg0.getName().compareTo(arg1.getName());
				}
			});
			
			logger.info("initializing from " + sourceDir + "; found " + files.length + " files");
			int counter = 0;
			for (File f : files) {
				String fileName = f.getName();
				if (isFileReplayable(fileName)) {
					counter++;
					logger.info("adding initial file " + f);
					sources.put(new StaticLogFileSource(f, parser));
					exclusionSet.add(f.getCanonicalPath());
				} 
			}
			logger.info("added " + counter + " files to queue: ");
		} catch (InterruptedException e) {
			logger.error("Unable to properly initialize iterator from existing contents of " + sourceDir, e);
			Thread.currentThread().interrupt();
			interrupted = true;
		}
		return exclusionSet;
	}
		
	/**
	 * Set up a watcher for create events to the sourceName directory, and when we get an appropriate
	 * addition, add it to the internal queue.
	 * 
	 * @param sourceName
	 */
	protected void monitor(String sourceName, Set<String> exclusionSet) throws Exception {
		if (null == sourceName) {
			throw new IllegalArgumentException("sourceName must not be null!");
		}

		final Path dir = Paths.get(sourceName);
		final WatchService service = FileSystems.getDefault().newWatchService();
		dir.register(service, StandardWatchEventKinds.ENTRY_CREATE);
		final SequentialLogFileListener listener = new SequentialLogFileListener(sources, parser, exclusionSet);

		Thread thread = new Thread(() -> watch(service, dir, listener), "directory-watcher " + sourceName);
		thread.setDaemon(true);
		synchronized (this) {
			watchService = service;
			watchThread = thread;
		}
		thread.start();

		logger.info("directory watcher registered on '" + sourceName + "'");
    }

	/**
	 * Watcher thread body: forwards file-creation events to the listener until
	 * the watch service is closed by {@link #shutdown()}.
	 */
	private static void watch(WatchService service, Path dir, SequentialLogFileListener listener) {
		String rootPath = dir.toString();
		try {
			while (true) {
				WatchKey key = service.take();
				for (WatchEvent<?> event : key.pollEvents()) {
					if (event.kind() == StandardWatchEventKinds.OVERFLOW) {
						logger.error("directory watcher event overflow on '" + rootPath + "'; file creation events were lost");
						continue;
					}
					Path name = (Path) event.context();
					listener.fileCreated(rootPath, name.toString());
				}
				if (!key.reset()) {
					logger.error("directory '" + rootPath + "' is no longer accessible; stopping watcher");
					return;
				}
			}
		} catch (ClosedWatchServiceException e) {
			// normal shutdown
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
		}
	}

}