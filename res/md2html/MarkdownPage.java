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
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Collections;

import org.commonmark.ext.gfm.tables.TablesExtension;
import org.commonmark.parser.Parser;
import org.commonmark.renderer.html.HtmlRenderer;

/**
 * Build tool: a Markdown document turned into a printable HTML page (A4 style), which the build prints to PDF with
 * a headless Chrome. <code>mermaid</code> code blocks become diagrams when a Mermaid script is given. Not part of
 * the Pontis bundles.
 * <pre>
 * java -cp commonmark.jar:commonmark-ext-gfm-tables.jar:. MarkdownPage &lt;in.md&gt; &lt;out.html&gt; &lt;title&gt; [mermaid.js]
 * </pre>
 */
public final class MarkdownPage
{
	private static final String STYLE = "@page { size: A4; margin: 18mm 16mm 20mm 16mm; }\n"
			+ "body { font-family: -apple-system, 'Helvetica Neue', Arial, sans-serif; font-size: 10pt; line-height: 1.45; color: #1b1b1b; }\n"
			+ "h1 { font-size: 20pt; border-bottom: 2px solid #2b5797; padding-bottom: 4px; color: #2b5797; }\n"
			+ "h2 { font-size: 14pt; margin-top: 22px; border-bottom: 1px solid #ccd; padding-bottom: 2px; color: #2b5797; page-break-after: avoid; }\n"
			+ "h3 { font-size: 11.5pt; margin-top: 16px; page-break-after: avoid; }\n"
			+ "code { font-family: Menlo, Consolas, 'DejaVu Sans Mono', monospace; font-size: 8.8pt; background: #f3f4f7; padding: 0 3px; border-radius: 3px; }\n"
			+ "pre { background: #f3f4f7; border: 1px solid #e1e3ea; border-radius: 4px; padding: 7px 9px; white-space: pre-wrap; page-break-inside: avoid; }\n"
			+ "pre code { background: none; padding: 0; }\n"
			+ "table { border-collapse: collapse; width: 100%; margin: 8px 0; font-size: 9pt; page-break-inside: avoid; }\n"
			+ "th, td { border: 1px solid #cfd3dc; padding: 3px 6px; text-align: left; vertical-align: top; }\n"
			+ "th { background: #e8ecf4; }\n"
			+ "a { color: #2b5797; text-decoration: none; }\n";

	private MarkdownPage()
	{
        //no need
	}

	/**
	 * Convert one Markdown file.
	 *
	 * @param args input Markdown file, output HTML file, document title, optional Mermaid script
	 * @throws IOException if a file cannot be read or written
	 */
	public static void main(String[] args) throws IOException
	{
		Path in = Paths.get(args[0]);
		Path out = Paths.get(args[1]);
		String title = args.length > 2 ? args[2] : in.getFileName().toString();

		Parser parser = Parser.builder().extensions(Collections.singletonList(TablesExtension.create())).build();
		HtmlRenderer renderer = HtmlRenderer.builder().extensions(Collections.singletonList(TablesExtension.create())).build();
		String body = renderer.render(parser.parse(new String(Files.readAllBytes(in), StandardCharsets.UTF_8)));

		String script = "";

		if (args.length > 3 && body.contains("<code class=\"language-mermaid\">"))
		{
			body = body.replaceAll("<pre><code class=\"language-mermaid\">([\\s\\S]*?)</code></pre>", "<pre class=\"mermaid\">$1</pre>");
			script = "<script>" + new String(Files.readAllBytes(Paths.get(args[3])), StandardCharsets.UTF_8) + "</script>\n"
					+ "<script>mermaid.initialize({ startOnLoad: true, theme: 'neutral' });</script>\n";
		}

		String page = "<!doctype html>\n<html><head><meta charset=\"utf-8\"><title>" + title + "</title>\n<style>\n" + STYLE
				+ "pre.mermaid { background: none; border: none; text-align: center; }\n"
				+ "</style></head>\n<body>\n" + body + script + "</body></html>\n";

		Files.createDirectories(out.toAbsolutePath().getParent());
		Files.write(out, page.getBytes(StandardCharsets.UTF_8));
	}
}
