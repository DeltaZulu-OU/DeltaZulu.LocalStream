namespace DeltaZulu.LocalStream.Tests;

/// <summary>Corrupt checkpoint diagnostics and explicit repair regression tests.</summary>
[TestClass]
public sealed class DurabilityTests
{
    public TestContext TestContext { get; set; } = null!;

    private static string CheckpointPath(string storageDir, string subscriptionId, string topic, int partition) =>
        Path.Combine(
            storageDir,
            "subscriptions",
            subscriptionId,
            topic,
            partition.ToString("D6", System.Globalization.CultureInfo.InvariantCulture) + ".checkpoint");

    [TestMethod]
    [DataRow("null")]
    [DataRow("{}")]
    [DataRow("{\"CommittedOffset\":0}")]
    [DataRow("{\"CommittedOffset\":-2,\"UpdatedUtc\":\"2026-12-01T00:00:00Z\"}")]
    [DataRow("{\"CommittedOffset\":9223372036854775807,\"UpdatedUtc\":\"2026-12-01T00:00:00Z\"}")]
    public async Task GetSubscriptionState_InvalidCheckpointDocumentIsNotTreatedAsAbsent(string json)
    {
        var dir = TestHost.NewStorageDir(TestContext);
        await using var host = await TestHost.StartAsync(TestHost.Options(dir));
        var path = CheckpointPath(dir, "archive", "agent.output", 0);
        Directory.CreateDirectory(Path.GetDirectoryName(path)!);
        File.WriteAllText(path, json);
        Assert.ThrowsExactly<CorruptCheckpointException>(() =>
            host.GetSubscriptionState("archive", "agent.output", 0));
    }

    [TestMethod]
    public async Task GetSubscriptionState_EmptyCheckpointFile_ThrowsCorruptCheckpointException()
    {
        var dir = TestHost.NewStorageDir(TestContext);

        await using (var host = await TestHost.StartAsync(TestHost.Options(dir)))
        {
            var producer = host.CreateProducer<TestEvent>();
            await producer.AppendAsync("agent.output", new TestEvent("s", "m0"));
            var consumer = host.CreateConsumer<TestEvent>("archive");
            var records = await TestHost.ReadAllAsync(consumer, "agent.output");
            await consumer.CommitAsync(records[0].Position);
        }

        var path = CheckpointPath(dir, "archive", "agent.output", 0);
        Assert.IsTrue(File.Exists(path), "the commit above must have written a checkpoint");
        File.WriteAllText(path, string.Empty);

        await using var restarted = await TestHost.StartAsync(TestHost.Options(dir));
        var exception = Assert.ThrowsExactly<CorruptCheckpointException>(
            () => restarted.GetSubscriptionState("archive", "agent.output", 0));

        Assert.AreEqual("archive", exception.SubscriptionId);
        Assert.AreEqual("agent.output", exception.Topic);
        Assert.AreEqual(0, exception.Partition);
        Assert.AreEqual(path, exception.Path);
        Assert.IsInstanceOfType<System.Text.Json.JsonException>(exception.InnerException);
    }

    [TestMethod]
    public async Task GetSubscriptionState_TruncatedCheckpointFile_ThrowsCorruptCheckpointException()
    {
        var dir = TestHost.NewStorageDir(TestContext);

        await using (var host = await TestHost.StartAsync(TestHost.Options(dir)))
        {
            var producer = host.CreateProducer<TestEvent>();
            await producer.AppendAsync("agent.output", new TestEvent("s", "m0"));
            var consumer = host.CreateConsumer<TestEvent>("archive");
            var records = await TestHost.ReadAllAsync(consumer, "agent.output");
            await consumer.CommitAsync(records[0].Position);
        }

        var path = CheckpointPath(dir, "archive", "agent.output", 0);
        var original = File.ReadAllText(path);
        File.WriteAllText(path, original[..(original.Length / 2)]);

        await using var restarted = await TestHost.StartAsync(TestHost.Options(dir));
        Assert.ThrowsExactly<CorruptCheckpointException>(
            () => restarted.GetSubscriptionState("archive", "agent.output", 0));
    }

    [TestMethod]
    public async Task RegisterConfiguredSubscriptions_CorruptCheckpoint_EscapesStartAsync()
    {
        var dir = TestHost.NewStorageDir(TestContext);

        await using (var host = await TestHost.StartAsync(TestHost.Options(dir)))
        {
            var producer = host.CreateProducer<TestEvent>();
            await producer.AppendAsync("agent.output", new TestEvent("s", "m0"));
            var consumer = host.CreateConsumer<TestEvent>("archive");
            var records = await TestHost.ReadAllAsync(consumer, "agent.output");
            await consumer.CommitAsync(records[0].Position);
        }

        var path = CheckpointPath(dir, "archive", "agent.output", 0);
        File.WriteAllText(path, string.Empty);

        var options = TestHost.Options(dir);
        options.Subscriptions.Add(new SubscriptionOptions
        {
            Id = "archive",
            Topic = "agent.output",
            StartPosition = StartPosition.Latest,
        });

        var restarted = new LocalStreamHost(options);
        await Assert.ThrowsExactlyAsync<CorruptCheckpointException>(() => restarted.StartAsync());
    }

    [TestMethod]
    public async Task GetSubscriptionState_RepairedAfterCorruption_SucceedsOnRetry()
    {
        var dir = TestHost.NewStorageDir(TestContext);

        await using var host = await TestHost.StartAsync(TestHost.Options(dir));
        var producer = host.CreateProducer<TestEvent>();
        await producer.AppendAsync("agent.output", new TestEvent("s", "m0"));
        var consumer = host.CreateConsumer<TestEvent>("archive");
        var records = await TestHost.ReadAllAsync(consumer, "agent.output");
        await consumer.CommitAsync(records[0].Position);

        var path = CheckpointPath(dir, "archive", "agent.output", 0);
        var original = File.ReadAllText(path);

        // Corrupt it behind the store's back (the in-process cache already
        // holds the good value from CommitAsync above, so force a fresh read
        // by using a distinct subscription id that has never been cached).
        var corruptPath = CheckpointPath(dir, "archive2", "agent.output", 0);
        Directory.CreateDirectory(Path.GetDirectoryName(corruptPath)!);
        File.WriteAllText(corruptPath, string.Empty);

        Assert.ThrowsExactly<CorruptCheckpointException>(
            () => host.GetSubscriptionState("archive2", "agent.output", 0));

        // A failed GetOrAdd factory does not cache the key, so repairing the
        // file and retrying must recover without restarting the host.
        File.WriteAllText(corruptPath, original);
        var state = host.GetSubscriptionState("archive2", "agent.output", 0);
        Assert.AreEqual(SubscriptionState.Active, state);
    }

}
