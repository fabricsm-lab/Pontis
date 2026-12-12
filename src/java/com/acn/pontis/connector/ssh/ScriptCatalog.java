package com.acn.pontis.connector.ssh;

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

import com.acn.pontis.api.connector.ConnectorException;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.regex.Pattern;

/**
 * Approved scripts of the node (D-120): files <code>&lt;id&gt;.sh</code> (POSIX shell) and <code>&lt;id&gt;.ps1</code>
 * (PowerShell) in one directory of the backend, maintained by the Karaf administrator. A message names only the id;
 * a script is read at each call, so a change needs no restart. CIF can neither add nor change a script.
 */
public final class ScriptCatalog
{
	/** Largest script, in bytes. */
	static final int MAX_SIZE = 256 * 1024;

	private static final Pattern ID = Pattern.compile("[A-Za-z0-9][A-Za-z0-9_.-]{0,99}");

	private final Path directory;

	/** Family of the interpreter of a script. */
	public enum Family
	{
		/** <code>.sh</code>: bash or sh. */
		POSIX,

		/** <code>.ps1</code>: Windows PowerShell or PowerShell 7. */
		POWERSHELL
	}

	/**
	 * An approved script.
	 *
	 * @param id     id of the script
	 * @param family interpreter family, from the extension
	 * @param text   text of the script
	 */
	public record Script(String id, Family family, String text)
	{
		@Override
		public String toString()
		{
			return id + " (" + family + ", " + text.length() + " chars)";
		}
	}

	/**
	 * Create the catalog.
	 *
	 * @param directory directory of the scripts
	 */
	public ScriptCatalog(Path directory)
	{
		this.directory = directory;
	}

	/**
	 * Get the directory of the scripts.
	 *
	 * @return directory
	 */
	public Path directory()
	{
		return directory;
	}

	/**
	 * Read an approved script.
	 *
	 * @param id id of the script (message setting <code>script</code>)
	 * @return script
	 * @throws ConnectorException CIF-400 for an invalid or unknown id, or a script present in both families
	 */
	public Script get(String id)
	{
		if (id == null || !ID.matcher(id).matches() || id.contains(".."))
		{
			throw new ConnectorException("CIF-400", "script", "the message names no valid script id", false);
		}
		Path posix = directory.resolve(id + ".sh");
		Path powershell = directory.resolve(id + ".ps1");
		boolean hasPosix = Files.isRegularFile(posix);
		boolean hasPowershell = Files.isRegularFile(powershell);
		if (hasPosix && hasPowershell)
		{
			throw new ConnectorException("CIF-400", "script", "script " + id + " exists as .sh and .ps1 on this node", false);
		}
		if (!hasPosix && !hasPowershell)
		{
			throw new ConnectorException("CIF-400", "script", "script " + id + " is not approved on this node (" + directory + ")", false);
		}
		Path file = hasPosix ? posix : powershell;
		try
		{
			if (Files.size(file) > MAX_SIZE) throw new ConnectorException("CIF-400", "script", "script " + id + " is larger than 256 KiB", false);
			String text = new String(Files.readAllBytes(file), StandardCharsets.UTF_8);
			if (text.startsWith("﻿")) text = text.substring(1);
			return new Script(id, hasPosix ? Family.POSIX : Family.POWERSHELL, text.replace("\r\n", "\n"));
		}
		catch (IOException e)
		{
			throw new ConnectorException("CIF-400", "script", "script " + id + " cannot be read on this node", false);
		}
	}
}
