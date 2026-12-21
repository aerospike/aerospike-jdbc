package com.aerospike.jdbc.util;

import com.aerospike.jdbc.AerospikeDriver;
import org.testng.annotations.Test;

import javax.xml.parsers.DocumentBuilderFactory;
import javax.xml.xpath.XPathFactory;
import java.io.File;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;

public class DriverVersionTest {

    @Test
    public void testDriverVersionIsMavenProjectVersion() throws Exception {
        String projectVersion = XPathFactory.newInstance().newXPath().evaluate("/project/version",
                DocumentBuilderFactory.newInstance().newDocumentBuilder().parse(new File("pom.xml")));
        assertFalse(projectVersion.isEmpty(), "no /project/version in pom.xml");
        String[] numbers = projectVersion.split("[.-]");

        assertEquals(Constants.DRIVER_VERSION, projectVersion);
        assertEquals(Constants.DRIVER_MAJOR_VERSION, Integer.parseInt(numbers[0]));
        assertEquals(Constants.DRIVER_MINOR_VERSION, Integer.parseInt(numbers[1]));

        AerospikeDriver driver = new AerospikeDriver();
        assertEquals(driver.getMajorVersion(), Constants.DRIVER_MAJOR_VERSION);
        assertEquals(driver.getMinorVersion(), Constants.DRIVER_MINOR_VERSION);
    }
}
