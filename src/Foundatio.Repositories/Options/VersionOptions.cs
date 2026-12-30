using System;
using Foundatio.Repositories.Options;

namespace Foundatio.Repositories
{
    public static class SetVersionsOptionsExtensions
    {
        internal const string SkipVersionCheckKey = "@SkipVersionCheck";

        /// <summary>Does the opposite of what its parameter says: <c>true</c> skips the version check and <c>false</c> keeps it.</summary>
        [Obsolete("VersionCheck does the opposite of what its parameter says. Replace VersionCheck(true) with SkipVersionCheck() and VersionCheck(false) with RequireVersionCheck().", error: true)]
        public static T VersionCheck<T>(this T options, bool shouldCheckVersion) where T : ICommandOptions
        {
            return options.BuildOption(SkipVersionCheckKey, shouldCheckVersion);
        }

        /// <summary>
        /// Overwrites the stored <see cref="Models.IVersioned"/> document whatever its version is. By default, saving a document
        /// fails when the stored one has a different version.
        /// </summary>
        public static T SkipVersionCheck<T>(this T options) where T : ICommandOptions
        {
            return options.BuildOption(SkipVersionCheckKey, true);
        }

        /// <summary>
        /// Checks the version again on options that <see cref="SkipVersionCheck{T}"/> was called on. New options don't need this,
        /// because the check is on by default.
        /// </summary>
        public static T RequireVersionCheck<T>(this T options) where T : ICommandOptions
        {
            return options.BuildOption(SkipVersionCheckKey, false);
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
