package logreplay.consumer;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;

import logreplay.producer.Producer;

import org.apache.hc.client5.http.classic.methods.HttpGet;
import org.apache.hc.client5.http.config.ConnectionConfig;
import org.apache.hc.client5.http.config.RequestConfig;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.client5.http.impl.classic.HttpClients;
import org.apache.hc.client5.http.impl.io.BasicHttpClientConnectionManager;
import org.apache.hc.core5.http.ClassicHttpResponse;
import org.apache.hc.core5.http.HttpEntity;
import org.apache.hc.core5.util.Timeout;
import org.apache.log4j.Logger;


public class HttpGetConsumer extends Consumer<HttpGet>  {
	private final Logger logger = Logger.getLogger(HttpGetConsumer.class);
	
	private final CloseableHttpClient http11Client;

	public HttpGetConsumer(Producer<HttpGet> producer) {
		super(producer);
		this.http11Client = createThreadSafeClient();
	}
	
	static final Timeout SOCKET_TIMEOUT = Timeout.ofMinutes(5); // timeout on socket reads (SO_TIMEOUT)
	static final Timeout CONNECT_TIMEOUT = Timeout.DISABLED; // no timeout on establishing a connection
	static final Timeout CONNECTION_REQUEST_TIMEOUT = Timeout.DISABLED; // no timeout waiting for the connection manager

	/**
	 * Creates a client for one consumer thread: a single HTTP/1.1 connection
	 * (each consumer has its own client), with the timeouts above.
	 */
	protected static CloseableHttpClient createThreadSafeClient() {
		return HttpClients.custom()
				.setConnectionManager(createConnectionManager())
				.setDefaultRequestConfig(createRequestConfig())
				// Replay requests as logged: don't add Accept-Encoding or decompress responses.
				.disableContentCompression()
				.build();
	}

	static BasicHttpClientConnectionManager createConnectionManager() {
		BasicHttpClientConnectionManager connectionManager = new BasicHttpClientConnectionManager();
		connectionManager.setConnectionConfig(ConnectionConfig.custom()
				.setSocketTimeout(SOCKET_TIMEOUT)
				.setConnectTimeout(CONNECT_TIMEOUT)
				.build());
		return connectionManager;
	}

	static RequestConfig createRequestConfig() {
		return RequestConfig.custom()
				.setConnectionRequestTimeout(CONNECTION_REQUEST_TIMEOUT)
				.build();
	}

	@Override
	protected long execute(HttpGet request) throws ConsumerException { 

		if (logger.isTraceEnabled()) { 
			logger.trace("request: " + request.toString());
		}

		final long requestStartTime = System.currentTimeMillis();
		long parseTime;

		try { 
			parseTime = http11Client.execute(request, response -> handleResponse(response, requestStartTime));
		} catch (IOException ioe) { 
			throw new ConsumerException("failed to execute request '" + request + "'", ioe);
		}

		if (logger.isTraceEnabled()) {
			logger.trace("issued request");
		}

		return parseTime - requestStartTime;
	}

	/**
	 * Reads the whole response body (so the connection can be reused) and
	 * returns the time at which it finished.
	 */
	private long handleResponse(ClassicHttpResponse response, long requestStartTime) throws IOException {
		long requestEndTime = System.currentTimeMillis();
		int statusCode = response.getCode();

		HttpEntity entity = response.getEntity();
		if (entity == null) {
			return requestEndTime;
		}

		long size = getContentSize(entity);
		long parseTime = System.currentTimeMillis();
		if (logger.isTraceEnabled()) {
			logger.trace("request: '" + (requestEndTime - requestStartTime) + "', data: '" + (parseTime - requestEndTime) + "', statusCode: "  + statusCode + "', size: " + size);
		}
		return parseTime;
	}
	
	@Override
	public void shutdown() {
		try {
			http11Client.close();
		} catch (IOException e) {
			logger.warn("error closing http client", e);
		}
	}

	/** Reads the entity to the end, returning its length in bytes. */
	long getContentSize(HttpEntity entity) throws IOException {
		try (InputStream stream = entity.getContent()) {
			return stream.transferTo(OutputStream.nullOutputStream());
		}
	}

}
