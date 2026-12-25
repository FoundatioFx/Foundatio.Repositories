using System.Text.RegularExpressions;

namespace Foundatio.Repositories.Elasticsearch.Utility;

internal static partial class PainlessScript
{
    // Strings are matched too, so that "https://example.com" doesn't count as a comment.
    [GeneratedRegex("""(?<string>'(?:\\.|[^'\\])*'|"(?:\\.|[^"\\])*")|//[^\r\n]*|/\*.*?\*/""", RegexOptions.Singleline)]
    private static partial Regex CommentRegex();

    /// <summary>
    /// Appends statements to a script. Painless rejects an empty statement, so this only adds a semicolon where the script doesn't
    /// end with one.
    /// </summary>
    public static string Append(string script, string statements)
    {
        string code = CommentRegex().Replace(script, "${string}").TrimEnd();
        string separator = code is [] or [.., ';' or '}'] ? "\n" : "\n;\n";
        return script + separator + statements;
    }
}
