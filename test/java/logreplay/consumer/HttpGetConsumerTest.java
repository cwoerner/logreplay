package logreplay.consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import logreplay.log.HttpLogEntry;
import logreplay.log.mapper.HttpGetHttpLogEntryMapper;

import org.apache.hc.client5.http.classic.methods.HttpGet;
import org.apache.hc.client5.http.config.ConnectionConfig;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.core5.http.io.entity.ByteArrayEntity;
import org.apache.hc.core5.http.ContentType;
import org.apache.hc.core5.util.Timeout;

import org.junit.jupiter.api.Test;

public class HttpGetConsumerTest {

	private static final String BODY = "replayed response body";

	@Test
	public void testCreateThreadSafeClient() throws Exception {
		try (CloseableHttpClient client = HttpGetConsumer.createThreadSafeClient()) {
			assertNotNull(client);
		}
		ConnectionConfig connectionConfig = HttpGetConsumer.createConnectionManager().getConnectionConfig();
		assertEquals(Timeout.ofMinutes(5), connectionConfig.getSocketTimeout());
		assertTrue(connectionConfig.getConnectTimeout().isDisabled(), "no connect timeout");
		assertTrue(HttpGetConsumer.createRequestConfig().getConnectionRequestTimeout().isDisabled(),
				"no connection request timeout");
	}

	/**
	 * Requests go out as they were logged: the path is not normalized, the
	 * logged headers are sent, and the client adds no Accept-Encoding.
	 */
	@Test
	public void testExecuteReplaysRequestVerbatim() throws Exception {
		try (ServerSocket server = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
			CompletableFuture<List<String>> received = CompletableFuture.supplyAsync(() -> serveOneRequest(server));

			HttpLogEntry entry = new HttpLogEntry(new Date(), "//index.html?a=b%20c");
			entry.addHeader("User-Agent", "Replayed Agent/1.0");
			entry.addHeader("X-Forwarded-For", "127.0.0.2");
			HttpGet get = new HttpGetHttpLogEntryMapper("http://127.0.0.1:" + server.getLocalPort()).map(entry);

			HttpGetConsumer consumer = new HttpGetConsumer(null);
			try {
				assertTrue(consumer.execute(get) >= 0);
			} finally {
				consumer.shutdown();
			}

			List<String> request = received.get(30, TimeUnit.SECONDS);
			assertEquals("GET //index.html?a=b%20c HTTP/1.1", request.get(0));
			assertTrue(request.contains("User-Agent: Replayed Agent/1.0"), request.toString());
			assertTrue(request.contains("X-Forwarded-For: 127.0.0.2"), request.toString());
			assertFalse(request.stream().anyMatch(h -> h.regionMatches(true, 0, "Accept-Encoding:", 0, 16)),
					request.toString());
		}
	}

	@Test
	public void testGetContentSizeReadsWholeEntity() throws IOException {
		byte[] body = new byte[100_000];
		HttpGetConsumer consumer = new HttpGetConsumer(null);
		try {
			assertEquals(body.length, consumer.getContentSize(new ByteArrayEntity(body, ContentType.APPLICATION_OCTET_STREAM)));
		} finally {
			consumer.shutdown();
		}
	}

	/** Reads one request's head from the socket, answers 200 with BODY, and returns the head's lines. */
	private static List<String> serveOneRequest(ServerSocket server) {
		try (Socket socket = server.accept()) {
			BufferedReader in = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.ISO_8859_1));
			List<String> lines = new ArrayList<String>();
			for (String line = in.readLine(); line != null && !line.isEmpty(); line = in.readLine()) {
				lines.add(line);
			}
			byte[] body = BODY.getBytes(StandardCharsets.US_ASCII);
			OutputStream out = socket.getOutputStream();
			out.write(("HTTP/1.1 200 OK\r\nContent-Length: " + body.length + "\r\nConnection: close\r\n\r\n")
					.getBytes(StandardCharsets.US_ASCII));
			out.write(body);
			out.flush();
			return lines;
		} catch (IOException e) {
			throw new RuntimeException(e);
		}
	}
}
