package logreplay.consumer;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;

import logreplay.producer.Producer;

import org.apache.http.HttpEntity;
import org.apache.http.HttpResponse;
import org.apache.http.client.ClientProtocolException;
import org.apache.http.client.config.RequestConfig;
import org.apache.http.client.methods.HttpGet;
import org.apache.http.config.Registry;
import org.apache.http.config.RegistryBuilder;
import org.apache.http.conn.socket.ConnectionSocketFactory;
import org.apache.http.conn.socket.PlainConnectionSocketFactory;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.impl.client.HttpClients;
import org.apache.http.impl.conn.BasicHttpClientConnectionManager;
import org.apache.log4j.Logger;


public class HttpGetConsumer extends Consumer<HttpGet>  {
	private final Logger logger = Logger.getLogger(HttpGetConsumer.class);
	
	private final CloseableHttpClient http11Client;

	public HttpGetConsumer(Producer<HttpGet> producer) {
		super(producer);
		this.http11Client = createThreadSafeClient();
	}
	
	static final int SOCKET_TIMEOUT_MS = 1000 * 60 * 5; // 5 min timeout on socket reads (SO_TIMEOUT)
	static final int CONNECT_TIMEOUT_MS = 0; // no timeout on establishing a connection
	static final int CONNECTION_REQUEST_TIMEOUT_MS = 0; // no timeout waiting for the connection manager

	/**
	 * Creates a client for one consumer thread: a single plain-http HTTP/1.1
	 * connection (each consumer has its own client), with the timeouts above.
	 */
	protected static CloseableHttpClient createThreadSafeClient() {
		RequestConfig config = RequestConfig.custom()
				.setSocketTimeout(SOCKET_TIMEOUT_MS)
				.setConnectTimeout(CONNECT_TIMEOUT_MS)
				.setConnectionRequestTimeout(CONNECTION_REQUEST_TIMEOUT_MS)
				// Send paths exactly as logged (e.g. "//index.html"); HttpClient 4.0 never normalized them.
				.setNormalizeUri(false)
				.build();

		Registry<ConnectionSocketFactory> schemes = RegistryBuilder.<ConnectionSocketFactory>create()
				.register("http", PlainConnectionSocketFactory.getSocketFactory())
				.build();

		return HttpClients.custom()
				.setConnectionManager(new BasicHttpClientConnectionManager(schemes))
				.setDefaultRequestConfig(config)
				// Replay requests as logged: don't add Accept-Encoding (HttpClient 4.0 never did).
				.disableContentCompression()
				.build();
	}

	@Override
	protected long execute(HttpGet request) throws ConsumerException { 

		if (logger.isTraceEnabled()) { 
			logger.trace("request: " + request.toString());
		}

		HttpResponse response;
		HttpEntity entity;
		int statusCode;
		long size;
		long requestStartTime, requestEndTime, parseTime;

		requestStartTime = System.currentTimeMillis();

		try { 
			response = http11Client.execute(request);
			requestEndTime = System.currentTimeMillis();

			statusCode = response.getStatusLine().getStatusCode();
			if (statusCode == -1) {
				//handle failure, log, re-request, and determine if time to throttle sending	        	
				logger.warn("failed to issue request (statusCode: " + statusCode + ")");
			}

			entity = response.getEntity();
			if (entity != null) {
				//Required to read the stream
				size = getContentSize(entity);
				parseTime = System.currentTimeMillis();
				if (logger.isTraceEnabled()) {
					logger.trace("request: '" + (requestEndTime - requestStartTime) + "', data: '" + (parseTime - requestEndTime) + "', statusCode: "  + statusCode + "', size: " + size);
				}

			} else { 
				parseTime = requestEndTime;
			}

		} catch (ClientProtocolException cpe) { 
			throw new ConsumerException("failed to execute http client", cpe);
		} catch (IOException ioe) { 
			throw new ConsumerException("failed to get content size from response", ioe);
		}

		if (logger.isTraceEnabled()) {
			logger.trace("issued request");
		}

		return parseTime - requestStartTime;
	}
	
	@Override
	public void shutdown() {
		try {
			http11Client.close();
		} catch (IOException e) {
			logger.warn("error closing http client", e);
		}
	}

	long getContentSize(HttpEntity entity) throws IOException {
		InputStream stream = null;
		BufferedReader reader = null;
		try { 
			long size = 0;
			stream = entity.getContent();
			reader = new BufferedReader(new InputStreamReader(stream));
			for (long bufferSize = 4096, skip = bufferSize; skip == bufferSize; size += (skip = reader.skip(bufferSize)))
				; // noop
			return size;
		} finally { 
			reader.close();
			stream.close();
		}
    }
	
}
