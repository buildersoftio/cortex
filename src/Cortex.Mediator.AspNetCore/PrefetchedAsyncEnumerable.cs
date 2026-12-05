using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;

namespace Cortex.Mediator.AspNetCore
{
    /// <summary>
    /// Wraps an enumerator whose first <c>MoveNextAsync</c> has already run. It yields that first item once,
    /// continues on the same enumerator and disposes it when enumeration ends or the wrapper is disposed.
    /// It can be enumerated only once.
    /// </summary>
    internal sealed class PrefetchedAsyncEnumerable<T> : IAsyncEnumerable<T>, IAsyncEnumerator<T>
    {
        private readonly IAsyncEnumerator<T> _source;
        private bool _firstPending;
        private int _enumerated;
        private int _disposed;

        public PrefetchedAsyncEnumerable(IAsyncEnumerator<T> source, bool hasFirst)
        {
            _source = source ?? throw new ArgumentNullException(nameof(source));
            _firstPending = hasFirst;
        }

        public T Current => _source.Current;

        public IAsyncEnumerator<T> GetAsyncEnumerator(CancellationToken cancellationToken = default)
        {
            if (Interlocked.Exchange(ref _enumerated, 1) != 0)
            {
                throw new InvalidOperationException("A prefetched stream can be enumerated only once.");
            }

            return this;
        }

        public async ValueTask<bool> MoveNextAsync()
        {
            if (_firstPending)
            {
                _firstPending = false;
                return true;
            }

            if (Volatile.Read(ref _disposed) != 0)
            {
                return false;
            }

            if (await _source.MoveNextAsync().ConfigureAwait(false))
            {
                return true;
            }

            await DisposeAsync().ConfigureAwait(false);
            return false;
        }

        public ValueTask DisposeAsync()
        {
            return Interlocked.Exchange(ref _disposed, 1) == 0
                ? _source.DisposeAsync()
                : default;
        }
    }
}
