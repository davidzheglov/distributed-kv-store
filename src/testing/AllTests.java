package testing;

import app_kvECS.ECSClient;
import org.apache.log4j.Level;

import app_kvServer.KVServer;
import junit.framework.Test;
import junit.framework.TestSuite;
import logger.LogSetup;


public class AllTests {
	static {
		try {
			new ECSClient(8080);
			Thread.sleep(1000);
			new KVServer(50000, 10, "FIFO");
			new LogSetup("logs/testing/test.log", Level.ERROR);
		} catch (Exception e) {
			e.printStackTrace();
		}
    }
	
	
	public static Test suite() {
		TestSuite clientSuite = new TestSuite("Basic Storage ServerTest-Suite");
//		clientSuite.addTestSuite(ConnectionTest.class);
		clientSuite.addTestSuite(InteractionTest.class); 
//		clientSuite.addTestSuite(AdditionalTest.class); // needs to be run independently
//		clientSuite.addTestSuite(M2AdditionalTest.class);
		return clientSuite;
	}
	
}
