package logreplay.consumer;

import junit.framework.TestCase;
import logreplay.consumer.HttpGetConsumer;

import org.apache.http.client.config.RequestConfig;
import org.apache.http.client.methods.Configurable;
import org.apache.http.impl.client.CloseableHttpClient;

public class HttpGetConsumerTest extends TestCase {

	public void testCreateThreadSafeClient() throws Exception {
		try (CloseableHttpClient client = HttpGetConsumer.createThreadSafeClient()) {
			assertNotNull(client);

			// The builder's client exposes its default request configuration.
			RequestConfig config = ((Configurable) client).getConfig();
			assertEquals(1000 * 60 * 5, config.getSocketTimeout());
			assertEquals(0, config.getConnectTimeout());
			assertEquals(0, config.getConnectionRequestTimeout());
			assertFalse("replayed paths must not be rewritten", config.isNormalizeUri());
		}
	}

}
