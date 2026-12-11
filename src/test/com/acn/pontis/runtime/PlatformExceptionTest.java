package com.acn.pontis.runtime;

/*
 * Copyright (c) 2026-2027 Pontis for Apache Karaf
 *
 * This library, Pontis bundle for Apache Karaf and the ServiceNow Common Integration Framework (CIF),
 * is free software ("Licensed Software"); you can redistribute it and/or modify it under the
 * terms of the GNU Lesser General Public License as published by the Free Software Foundation;
 * either version 2.1 of the License, or (at your option) any later version.
 *
 * This library is distributed in the hope that it will be useful, but WITHOUT ANY WARRANTY;
 * including but not limited to, the implied warranty of MERCHANTABILITY, NONINFRINGEMENT,
 * or FITNESS FOR A PARTICULAR PURPOSE. See the GNU Lesser General Public License for more details.
 */

import com.acn.pontis.api.model.PlatformError;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class PlatformExceptionTest
{
	@Test
	void httpStatusOfTheSynchronousEndpoint()
	{
		assertEquals(400, PlatformException.Code.CIF_400.httpStatus());
		assertEquals(403, PlatformException.Code.CIF_403.httpStatus());
		assertEquals(409, PlatformException.Code.CIF_409.httpStatus());
		assertEquals(413, PlatformException.Code.CIF_413.httpStatus());
		assertEquals(503, PlatformException.Code.CIF_424.httpStatus());
		assertEquals(504, PlatformException.Code.CIF_504.httpStatus());
		assertEquals(508, PlatformException.Code.CIF_508.httpStatus());
		assertEquals(426, new PlatformException(PlatformException.Code.CIF_400, PlatformException.REASON_CONTRACT, "x").getHttpStatus());
	}

	@Test
	void codes()
	{
		assertSame(PlatformException.Code.CIF_424, PlatformException.Code.of("CIF-424"));
		assertNull(PlatformException.Code.of("CIF-999"));
		assertTrue(PlatformException.Code.CIF_424.retryable());
		assertFalse(PlatformException.Code.CIF_409.retryable());
	}

	@Test
	void messageIsMasked()
	{
		PlatformError error = new PlatformException(PlatformException.Code.CIF_502, null, "login failed with password=s3cr3t").toError();

		assertEquals("CIF-502", error.code());
		assertTrue(error.retryable());
		assertFalse(error.message().contains("s3cr3t"));
	}
}
