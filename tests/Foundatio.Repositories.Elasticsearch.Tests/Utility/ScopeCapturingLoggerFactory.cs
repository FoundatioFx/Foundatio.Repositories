using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using Microsoft.Extensions.Logging;

namespace Foundatio.Repositories.Elasticsearch.Tests.Utility;

public sealed record CapturedLogEntry(string Category, LogLevel Level, string Message, IReadOnlyDictionary<string, object?> Scope);

public sealed class ScopeCapturingLoggerFactory(ILoggerFactory innerFactory) : ILoggerFactory
{
    private readonly LoggerExternalScopeProvider _scopeProvider = new();
    private readonly ConcurrentQueue<CapturedLogEntry> _entries = new();

    public IReadOnlyCollection<CapturedLogEntry> Entries => _entries.ToArray();

    public ILogger CreateLogger(string categoryName)
    {
        return new CapturingLogger(categoryName, innerFactory.CreateLogger(categoryName), _scopeProvider, _entries);
    }

    public void AddProvider(ILoggerProvider provider)
    {
        innerFactory.AddProvider(provider);
    }

    public void Dispose()
    {
    }

    private sealed class CapturingLogger(string category, ILogger inner, LoggerExternalScopeProvider scopeProvider, ConcurrentQueue<CapturedLogEntry> entries) : ILogger
    {
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull
        {
            var innerScope = inner.BeginScope(state);
            var capturedScope = scopeProvider.Push(state);

            return new CompositeScope(capturedScope, innerScope);
        }

        public bool IsEnabled(LogLevel logLevel)
        {
            return true;
        }

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            var scope = new Dictionary<string, object?>();
            scopeProvider.ForEachScope((current, properties) =>
            {
                if (current is not IEnumerable<KeyValuePair<string, object?>> pairs)
                    return;

                foreach (var pair in pairs)
                    properties[pair.Key] = pair.Value;
            }, scope);

            entries.Enqueue(new CapturedLogEntry(category, logLevel, formatter(state, exception), scope));

            if (inner.IsEnabled(logLevel))
                inner.Log(logLevel, eventId, state, exception, formatter);
        }
    }

    private sealed class CompositeScope(params IDisposable?[] scopes) : IDisposable
    {
        public void Dispose()
        {
            foreach (var scope in scopes.Reverse())
                scope?.Dispose();
        }
    }
}
