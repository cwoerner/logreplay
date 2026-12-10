package logreplay.log.mapper;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.net.URISyntaxException;
import java.util.Date;

import logreplay.log.HttpLogEntry;
import logreplay.log.mapper.HttpGetHttpLogEntryMapper;
import logreplay.log.mapper.HttpLogEntryMapper;

import org.apache.hc.client5.http.classic.methods.HttpGet;

import org.junit.jupiter.api.Test;


public class HttpGetHttpLogEntryMapperTest {

	@Test
	public void testMap() throws URISyntaxException { 
		HttpLogEntryMapper<HttpGet> mapper = new HttpGetHttpLogEntryMapper("http://www.unittest.com");
		HttpLogEntry httpReq = new HttpLogEntry(new Date(), "/path/to/something?x=y&z=123");
		httpReq.addHeader("Referer", "http://www.google.com");
		httpReq.addHeader("User-Agent", "Unit Test/1.0");
		httpReq.addHeader("X-Forwarded-For", "127.0.0.1,127.0.0.2");
		HttpGet get = mapper.map(httpReq);
		
		assertEquals(get.getMethod(), HttpGet.METHOD_NAME);
		
		assertEquals("www.unittest.com", get.getUri().getHost());
		assertEquals("/path/to/something", get.getUri().getPath());
		assertEquals("http", get.getUri().getScheme());
		assertEquals("x=y&z=123", get.getUri().getQuery());
	}
}
