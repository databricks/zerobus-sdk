using NUnit.Framework;

namespace Databricks.Zerobus.IntegrationTests;

[TestFixture]
public class ConcurrentLifetimeIntegrationTests : IntegrationTestBase
{
    [TestCase(false)]
    [TestCase(true)]
    public async Task IngestCloseDisposeAndRecreatePreserveAcceptedRecords(bool asynchronous)
    {
        await using var fixture = await MockServerFixture.StartAsync();
        using var sdk = CreateDefaultSdk(fixture);
        var options = CreateDefaultOptions() with { FlushTimeout = TimeSpan.FromSeconds(5) };
        var auth = StreamAuth.Headers(new TestHeadersProvider());

        // Alternate between active streams and streams ready to be recreated.
        for (int round = 0; round < 12; round++)
        {
            var table = $"{TestTableName}_{round}";
            fixture.MockServer.InjectResponses(table,
            [
                MockResponses.CreateStreamResponse("source"),
                MockResponses.RecordAckResponse(0),
                MockResponses.RecordAckResponse(1),
                MockResponses.RecordAckResponse(2),
                MockResponses.CreateStreamResponse("replacement"),
                MockResponses.RecordAckResponse(0),
            ]);
            using var source = sdk.CreateJsonStream(new TableProperties(table), auth, options);
            ulong before = fixture.MockServer.GetWriteCount();
            source.IngestRecord("{}");
            await fixture.MockServer.WaitForWritesAsync(before + 1);
            if (round % 2 != 0) source.Close();

            var start = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            int accepted = 0;
            JsonZerobusStream? replacement = null;

            async Task Race(Func<Task> operation, bool allowInvalidState = false)
            {
                await start.Task;
                try
                {
                    await operation();
                }
                catch (ObjectDisposedException)
                {
                    // Disposal or a successful recreation took ownership first.
                }
                catch (ZerobusException error) when (allowInvalidState && error.ErrorCode == ZerobusErrorCode.InvalidState)
                {
                    // Ingest cannot enter a closed stream. Recreation needs a closed stream.
                }
            }

            async Task Ingest()
            {
                if (asynchronous) await source.IngestRecordAsync("{}");
                else source.IngestRecord("{}");
                Interlocked.Increment(ref accepted);
            }

            async Task DisposeSource()
            {
                await start.Task;
                if (asynchronous) await source.DisposeAsync();
                else source.Dispose();
            }

            var racers = Task.WhenAll(
                Race(Ingest, allowInvalidState: true),
                Race(Ingest, allowInvalidState: true),
                Race(async () =>
                {
                    if (asynchronous) await source.CloseAsync();
                    else source.Close();
                }),
                Race(async () =>
                {
                    replacement = asynchronous
                        ? await sdk.RecreateStreamAsync(source)
                        : sdk.RecreateStream(source);
                }, allowInvalidState: true),
                DisposeSource());
            start.SetResult();
            await racers.WaitAsync(TimeSpan.FromSeconds(15));

            using (replacement)
            {
                Assert.Throws<ObjectDisposedException>(() => source.IngestRecord("{}"));
                Assert.That(fixture.MockServer.GetWriteCount(), Is.EqualTo(before + 1 + (ulong)accepted));
                if (replacement is null) continue;
                replacement.IngestRecord("{}");
                await replacement.FlushAsync().WaitAsync(TimeSpan.FromSeconds(10));
                Assert.That(fixture.MockServer.GetWriteCount(), Is.EqualTo(before + 2 + (ulong)accepted));
            }
        }
    }
}
