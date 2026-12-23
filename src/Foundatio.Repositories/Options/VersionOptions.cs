using System;
using Foundatio.Repositories.Options;

namespace Foundatio.Repositories
{
    public static class SetVersionsOptionsExtensions
    {
        internal const string SkipVersionCheckKey = "@SkipVersionCheck";

        /// <summary>
        /// Sets whether saving or removing an <see cref="Models.IVersioned"/> document fails when the stored document has a
        /// different version, and whether a patch by ID that reads the document first notices that it changed before the write.
        /// The check is on by default.
        /// </summary>
        /// <param name="options">The options to change.</param>
        /// <param name="shouldCheckVersion"><c>true</c> to check the version, <c>false</c> to write regardless of it.</param>
        [Obsolete("Use SkipVersionCheck() to write without a version check. The check is on by default. Up to 8.0.1 this method did the opposite of what its parameter says.")]
        public static T VersionCheck<T>(this T options, bool shouldCheckVersion) where T : ICommandOptions
        {
            return options.BuildOption(SkipVersionCheckKey, !shouldCheckVersion);
        }

        /// <summary>Overwrites or removes the stored document whatever its version is.</summary>
        public static T SkipVersionCheck<T>(this T options) where T : ICommandOptions
        {
            return options.BuildOption(SkipVersionCheckKey, true);
        }
    }
}

namespace Foundatio.Repositories.Options
{
    public static class ReadVersionOptionsExtensions
    {
        public static bool ShouldSkipVersionCheck(this ICommandOptions options)
        {
            return options.SafeGetOption(SetVersionsOptionsExtensions.SkipVersionCheckKey, false);
        }
    }
}
