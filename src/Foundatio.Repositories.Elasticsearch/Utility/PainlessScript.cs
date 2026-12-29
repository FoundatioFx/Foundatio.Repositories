using System.Text.RegularExpressions;

namespace Foundatio.Repositories.Elasticsearch.Utility;

internal static partial class PainlessScript
{
    // String and regular expression literals are matched too, so that "//" in them doesn't count as a comment.
    // As in Painless, a slash after a value is a division and doesn't start a regular expression.
    [GeneratedRegex("""(?<literal>'(?:\\.|[^'\\])*'|"(?:\\.|[^"\\])*"|(?<=(?:^|[=~(,;:?!&|\[{<>+\-*%]|\breturn)\s*)/(?![/*])(?:\\[^\r\n]|[^/\\\r\n])+/)|//[^\r\n]*|/\*.*?\*/""", RegexOptions.Singleline)]
    private static partial Regex CommentRegex();

    /// <summary>
    /// Appends statements to a script, which may lack its last semicolon or end with a comment.
    /// </summary>
    public static string Append(string script, string statements)
    {
        // Painless rejects a second semicolon, so one is only added when the code without its comments doesn't end with one.
        string code = CommentRegex().Replace(script, "${literal}").TrimEnd();
        string separator = code is [] or [.., ';' or '}'] ? "\n" : "\n;\n";
        return script + separator + statements;
    }
}
