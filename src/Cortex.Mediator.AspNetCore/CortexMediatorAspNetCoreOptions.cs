using System;
using System.Collections.Generic;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.WebUtilities;

namespace Cortex.Mediator.AspNetCore
{
    /// <summary>
    /// Options for <see cref="CortexMediatorExceptionHandler"/>: maps exception types to ProblemDetails responses.
    /// </summary>
    public sealed class CortexMediatorAspNetCoreOptions
    {
        private readonly Dictionary<Type, Func<Exception, ProblemDetails>> _mappings =
            new Dictionary<Type, Func<Exception, ProblemDetails>>();

        /// <summary>
        /// Maps <typeparamref name="TException"/> (and its derived types, unless they have their own mapping)
        /// to a response with the given status code. The exception message is never written to the response.
        /// </summary>
        public CortexMediatorAspNetCoreOptions Map<TException>(int statusCode) where TException : Exception
        {
            _mappings[typeof(TException)] = _ => new ProblemDetails
            {
                Status = statusCode,
                Title = ReasonPhrases.GetReasonPhrase(statusCode)
            };
            return this;
        }

        /// <summary>
        /// Maps <typeparamref name="TException"/> (and its derived types, unless they have their own mapping)
        /// to the <see cref="ProblemDetails"/> returned by <paramref name="factory"/>.
        /// The response status is <see cref="ProblemDetails.Status"/>, or 500 when it is not set.
        /// </summary>
        public CortexMediatorAspNetCoreOptions Map<TException>(Func<TException, ProblemDetails> factory) where TException : Exception
        {
            if (factory == null)
            {
                throw new ArgumentNullException(nameof(factory));
            }

            _mappings[typeof(TException)] = exception => factory((TException)exception);
            return this;
        }

        /// <summary>
        /// Finds the mapping for the most specific registered type, walking up the base types of <paramref name="exception"/>.
        /// </summary>
        internal bool TryCreateProblemDetails(Exception exception, out ProblemDetails problemDetails)
        {
            for (var type = exception.GetType(); type != null; type = type.BaseType)
            {
                if (_mappings.TryGetValue(type, out var factory))
                {
                    problemDetails = factory(exception);
                    return true;
                }
            }

            problemDetails = null;
            return false;
        }
    }
}
