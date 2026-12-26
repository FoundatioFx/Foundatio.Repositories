using System;
using System.Text.RegularExpressions;

namespace Foundatio.Repositories.Elasticsearch.Utility;

internal static partial class PainlessScript
{
    // Strings are matched too, so that "https://example.com" doesn't count as a comment.
    [GeneratedRegex("""(?<string>'(?:\\.|[^'\\])*'|"(?:\\.|[^"\\])*")|//[^\r\n]*|/\*.*?\*/""", RegexOptions.Singleline)]
    private static partial Regex CommentRegex();

    /// <summary>
    /// Appends statements to a script, which may lack its last semicolon or end with a comment.
    /// </summary>
    public static string Append(string script, string statements)
    {
        // Painless rejects a second semicolon. The script is checked as it is first, because a regular expression can contain "//".
        bool isTerminated = IsTerminated(script) || IsTerminated(CommentRegex().Replace(script, "${string}"));
        return script + (isTerminated ? "\n" : "\n;\n") + statements;
    }

    private static bool IsTerminated(ReadOnlySpan<char> code) => code.TrimEnd() is [] or [.., ';' or '}'];
}
