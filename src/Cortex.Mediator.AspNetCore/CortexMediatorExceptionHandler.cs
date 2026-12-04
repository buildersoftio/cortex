using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Cortex.Mediator.Exceptions;
using Microsoft.AspNetCore.Diagnostics;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;
using Microsoft.Extensions.Options;

namespace Cortex.Mediator.AspNetCore
{
    /// <summary>
    /// Turns <see cref="ValidationException"/>, cancelled requests and exceptions registered through
    /// <see cref="CortexMediatorAspNetCoreOptions"/> into HTTP responses. Other exceptions are left to the next handler.
    /// </summary>
    public sealed class CortexMediatorExceptionHandler : IExceptionHandler
    {
        private readonly IProblemDetailsService _problemDetailsService;
        private readonly CortexMediatorAspNetCoreOptions _options;

        public CortexMediatorExceptionHandler(
            IProblemDetailsService problemDetailsService,
            IOptions<CortexMediatorAspNetCoreOptions> options)
        {
            _problemDetailsService = problemDetailsService;
            _options = options.Value;
        }

        public async ValueTask<bool> TryHandleAsync(
            HttpContext httpContext,
            Exception exception,
            CancellationToken cancellationToken)
        {
            ProblemDetails problemDetails;

            if (exception is ValidationException validationException)
            {
                problemDetails = new ValidationProblemDetails(
                    validationException.Errors.ToDictionary(e => e.Key, e => e.Value))
                {
                    Status = StatusCodes.Status400BadRequest
                };
            }
            else if (exception is OperationCanceledException && httpContext.RequestAborted.IsCancellationRequested)
            {
                if (!httpContext.Response.HasStarted)
                {
                    httpContext.Response.StatusCode = StatusCodes.Status499ClientClosedRequest;
                }

                return true;
            }
            else if (!_options.TryCreateProblemDetails(exception, out problemDetails))
            {
                return false;
            }

            var status = problemDetails.Status ?? StatusCodes.Status500InternalServerError;
            problemDetails.Status = status;
            httpContext.Response.StatusCode = status;

            return await _problemDetailsService.TryWriteAsync(new ProblemDetailsContext
            {
                HttpContext = httpContext,
                ProblemDetails = problemDetails,
                Exception = exception
            });
        }
    }
}
