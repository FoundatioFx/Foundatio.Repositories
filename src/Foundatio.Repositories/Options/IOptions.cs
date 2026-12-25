using System;
using System.Collections;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using Foundatio.Repositories.Extensions;
using Foundatio.Repositories.Utility;

namespace Foundatio.Repositories.Options;

public interface IOptions
{
    IOptionsDictionary Values { get; }
}

public interface IOptionsDictionary : IEnumerable<KeyValuePair<string, object>>
{
    void Set(string name, object value);
    bool Contains(string name);
    bool Remove(string name);
    [return: MaybeNull]
    [return: NotNullIfNotNull(nameof(defaultValue))]
    T Get<T>(string name, T defaultValue = default!);
}

public class OptionsDictionary : IOptionsDictionary
{
    protected readonly IDictionary<string, object> _options = new Dictionary<string, object>(StringComparer.OrdinalIgnoreCase);

    public void Set(string name, object value)
    {
        _options[name] = value;
    }

    public bool Contains(string name)
    {
        return _options.ContainsKey(name);
    }

    public bool Remove(string name)
    {
        return _options.Remove(name);
    }

    public T Get<T>(string name, T defaultValue)
    {
        if (!_options.ContainsKey(name))
            return defaultValue;

        object data = _options[name];
        if (data is null)
            return defaultValue;

        if (data is not T)
        {
            try
            {
                if (TypeHelper.ToType<T>(data) is T converted)
                    return converted;

                return defaultValue;
            }
            catch
            {
                throw new ArgumentException($"Option \"{name}\" is not compatible with the requested type \"{typeof(T).FullName}\".");
            }
        }

        return (T)data;
    }

    public IEnumerator<KeyValuePair<string, object>> GetEnumerator()
    {
        return _options.GetEnumerator();
    }

    IEnumerator IEnumerable.GetEnumerator()
    {
        return _options.GetEnumerator();
    }
}

public abstract class OptionsBase : IOptions
{
    public IOptionsDictionary Values { get; internal set; } = new OptionsDictionary();
}

public static class OptionsExtensions
{
    public static T BuildOption<T>(this T options, string name, object value) where T : IOptions
    {
        if (options == null)
            throw new ArgumentNullException(nameof(options));

        options.Values.Set(name, value);
        return options;
    }

    [return: MaybeNull]
    [return: NotNullIfNotNull(nameof(defaultValue))]
    public static T SafeGetOption<T>(this IOptions? options, string name, T defaultValue = default!)
    {
        if (options == null)
            return defaultValue;

        return options.Values.Get(name, defaultValue);
    }

    public static bool SafeHasOption(this IOptions? options, string name)
    {
        if (options == null)
            return false;

        return options.Values.Contains(name);
    }

    public static ICollection<T> SafeGetCollection<T>(this IOptions? options, string name)
    {
        if (options == null)
            return new List<T>();

        return options.Values.Get(name, new List<T>());
    }

    public static TOptions AddCollectionOptionValue<TOptions, TValue>(this TOptions options, string name, TValue value) where TOptions : IOptions
    {
        if (options == null)
            throw new ArgumentNullException(nameof(options));

        var setOption = new List<TValue>(options.SafeGetCollection<TValue>(name));
        setOption.Add(value);
        options.Values.Set(name, setOption);

        return options;
    }

    public static TOptions AddCollectionOptionValue<TOptions, TValue>(this TOptions options, string name, IEnumerable<TValue> values) where TOptions : IOptions
    {
        if (options == null)
            throw new ArgumentNullException(nameof(options));

        var setOption = new List<TValue>(options.SafeGetCollection<TValue>(name));
        setOption.AddRange(values);
        options.Values.Set(name, setOption);

        return options;
    }

    public static ISet<T> SafeGetSet<T>(this IOptions? options, string name)
    {
        if (options == null)
            return new HashSet<T>();

        return options.Values.Get(name, new HashSet<T>());
    }

    /// <summary>
    /// Adds a value to a set option. Values that differ only by case are treated as duplicates.
    /// </summary>
    public static T AddSetOptionValue<T>(this T options, string name, string value) where T : IOptions
    {
        return options.AddSetOptionValue(name, value, StringComparer.OrdinalIgnoreCase);
    }

    /// <summary>
    /// Adds values to a set option. Values that differ only by case are treated as duplicates.
    /// </summary>
    public static T AddSetOptionValue<T>(this T options, string name, IEnumerable<string> values) where T : IOptions
    {
        return options.AddSetOptionValue(name, values, StringComparer.OrdinalIgnoreCase);
    }

    internal static T AddSetOptionValue<T>(this T options, string name, string value, StringComparer comparer) where T : IOptions
    {
        if (options == null)
            throw new ArgumentNullException(nameof(options));

        var setOption = new HashSet<string>(options.SafeGetSet<string>(name), comparer);
        setOption.Add(value);
        options.Values.Set(name, setOption);

        return options;
    }

    internal static T AddSetOptionValue<T>(this T options, string name, IEnumerable<string> values, StringComparer comparer) where T : IOptions
    {
        if (options == null)
            throw new ArgumentNullException(nameof(options));

        var setOption = new HashSet<string>(options.SafeGetSet<string>(name), comparer);
        setOption.AddRange(values);
        options.Values.Set(name, setOption);

        return options;
    }

    public static T Clone<T>(this IOptions source) where T : IOptions, new()
    {
        var clone = new T();

        // The clone shares the collections. That is safe because adding a value to one copies it first.
        if (source != null)
            foreach (var kvp in source.Values)
                clone.Values.Set(kvp.Key, kvp.Value);

        return clone;
    }

    public static ICommandOptions Clone(this ICommandOptions source)
    {
        return source.Clone<CommandOptions>();
    }

    public static ICommandOptions<T> Clone<T>(this ICommandOptions<T> source) where T : class
    {
        return source.Clone<CommandOptions<T>>();
    }

    public static IRepositoryQuery Clone(this IRepositoryQuery source)
    {
        return source.Unwrap() is RepositoryQuery query ? query.Copy() : source.Clone<RepositoryQuery>();
    }

    public static T MergeFrom<T>(this T target, IOptions source, bool overrideExisting = true) where T : IOptions
    {
        if (target == null)
            throw new ArgumentNullException(nameof(target));

        if (source == null)
            return target;

        foreach (var kvp in source.Values)
        {
            // TODO: Collection option values should get added to instead of replaced
            if (overrideExisting || !target.Values.Contains(kvp.Key))
                target.Values.Set(kvp.Key, kvp.Value);
        }

        return target;
    }
}
