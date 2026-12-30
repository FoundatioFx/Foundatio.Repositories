using System;
using Foundatio.Repositories.Options;

namespace Foundatio.Repositories
{
    public static class SetVersionsOptionsExtensions
    {
        internal const string SkipVersionCheckKey = "@SkipVersionCheck";

        /// <summary>Does the opposite of what its parameter says: <c>true</c> skips the version check and <c>false</c> keeps it.</summary>
        [Obsolete("VersionCheck does the opposite of what its parameter says. Replace VersionCheck(true) with SkipVersionCheck() and remove VersionCheck(false), because the check is on by default.", error: true)]
        public static T VersionCheck<T>(this T options, bool shouldCheckVersion) where T : ICommandOptions
        {
            return options.BuildOption(SkipVersionCheckKey, shouldCheckVersion);
        }

        /// <summary>
        /// Overwrites or removes the stored <see cref="Models.IVersioned"/> document whatever its version is. By default, saving
        /// or removing a document fails when the stored one has a different version, and a patch by ID that reads the document
        /// first notices that it changed before the write.
        /// </summary>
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
