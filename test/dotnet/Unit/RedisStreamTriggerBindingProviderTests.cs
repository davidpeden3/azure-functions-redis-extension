using FakeItEasy;
using Microsoft.Azure.WebJobs.Host.Triggers;
using Microsoft.Extensions.Azure;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging;
using System;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using Xunit;

namespace Microsoft.Azure.WebJobs.Extensions.Redis.Tests.Unit
{
    public class RedisStreamTriggerBindingProviderTests
    {
        [Fact]
        public async Task TryCreateAsync_ParameterWithoutAttribute_ReturnsNullWithoutLoggingAsync()
        {
            ILogger logger = A.Fake<ILogger>();
            RedisStreamTriggerBindingProvider bindingProvider = new RedisStreamTriggerBindingProvider(A.Fake<IConfiguration>(), A.Fake<AzureComponentFactory>(), A.Fake<INameResolver>(), new RedisOptions(), logger);
            ParameterInfo parameter = ((Action<string>)FunctionWithoutRedisTrigger).Method.GetParameters()[0];

            ITriggerBinding binding = await bindingProvider.TryCreateAsync(new TriggerBindingProviderContext(parameter, CancellationToken.None));

            Assert.Null(binding);
            Assert.Empty(Fake.GetCalls(logger));
        }

        private static void FunctionWithoutRedisTrigger(string message)
        {
        }
    }
}
