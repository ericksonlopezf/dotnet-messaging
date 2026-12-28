// Copyright © Erickson Lopez. MIT License.
using System;
using System.Runtime.CompilerServices;
using System.Threading;

namespace EricksonLopez.Messaging.Kafka.Tests;

internal static class KafkaTestThreadPoolModuleInitializer
{
    [ModuleInitializer]
    internal static void Initialize()
    {
        ThreadPool.GetMinThreads(out int workerThreads, out int completionPortThreads);
        ThreadPool.SetMinThreads(
            Math.Max(workerThreads, 32),
            Math.Max(completionPortThreads, 32));
    }
}
