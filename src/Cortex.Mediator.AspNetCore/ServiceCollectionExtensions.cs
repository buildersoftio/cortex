using System;
using Microsoft.Extensions.DependencyInjection;

namespace Cortex.Mediator.AspNetCore
{
    public static class ServiceCollectionExtensions
    {
        /// <summary>
        /// Registers ProblemDetails and <see cref="CortexMediatorExceptionHandler"/>.
        /// The application must still call <c>app.UseExceptionHandler()</c>.
        /// </summary>
        public static IServiceCollection AddCortexMediatorAspNetCore(
            this IServiceCollection services,
            Action<CortexMediatorAspNetCoreOptions> configure = null)
        {
            if (services == null)
            {
                throw new ArgumentNullException(nameof(services));
            }

            services.AddProblemDetails();
            services.AddExceptionHandler<CortexMediatorExceptionHandler>();
            services.AddOptions<CortexMediatorAspNetCoreOptions>();
            if (configure != null)
            {
                services.Configure(configure);
            }

            return services;
        }
    }
}
