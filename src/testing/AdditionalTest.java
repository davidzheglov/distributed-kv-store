package testing;

import org.junit.Test;

import junit.framework.TestCase;

public class AdditionalTest extends TestCase {
	
	// TODO add your test cases, at least 3
//
//	@Test
//	public static void main(String[] args) throws Exception {
//			// Measure PUT throughput
//			long startTime = System.nanoTime();
//			for (int i = 0; i < 1000; i++) {
//				sendPutRequest("http://yourserver.com/api/data", "data" + i);
//			}
//			long endTime = System.nanoTime();
//			long duration = endTime - startTime;
//			System.out.println("PUT Throughput: " + (1000 / TimeUnit.NANOSECONDS.toSeconds(duration)) + " requests/second");
//
//			// Measure GET throughput
//			startTime = System.nanoTime();
//			for (int i = 0; i < 1000; i++) {
//				sendGetRequest("http://yourserver.com/api/data/" + i);
//			}
//			endTime = System.nanoTime();
//			duration = endTime - startTime;
//			System.out.println("GET Throughput: " + (1000 / TimeUnit.NANOSECONDS.toSeconds(duration)) + " requests/second");
//		}
//
//		private static void sendPutRequest(String urlString, String data) throws Exception {
//			URL url = new URL(urlString);
//			HttpURLConnection connection = (HttpURLConnection) url.openConnection();
//			connection.setRequestMethod("PUT");
//			connection.setDoOutput(true);
//			try (OutputStream os = connection.getOutputStream()) {
//				os.write(data.getBytes());
//				os.flush();
//			}
//			connection.getResponseCode(); // To trigger the request
//		}
//
//		private static void sendGetRequest(String urlString) throws Exception {
//			URL url = new URL(urlString);
//			HttpURLConnection connection = (HttpURLConnection) url.openConnection();
//			connection.setRequestMethod("GET");
//			connection.getResponseCode(); // To trigger the request
//		}
}
