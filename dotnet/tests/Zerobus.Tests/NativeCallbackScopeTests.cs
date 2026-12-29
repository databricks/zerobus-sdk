using Databricks.Zerobus.Native;
using NUnit.Framework;

namespace Databricks.Zerobus.Tests;

[TestFixture]
public class NativeCallbackScopeTests
{
    [Test]
    public async Task CapturedNestedScopeHonorsRemainingOuterScope()
    {
        var proceed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Task<bool> captured;
        using (new NativeCallbackScope())
        {
            using (new NativeCallbackScope())
                captured = Task.Run(async () =>
                {
                    await proceed.Task;
                    return NativeCallbackScope.IsActive;
                });
            proceed.SetResult();
            Assert.That(await captured, Is.True);
        }
        Assert.That(NativeCallbackScope.IsActive, Is.False);
    }

    [Test]
    public async Task CapturedScopeStopsApplyingAfterCallbackReturns()
    {
        var proceed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Task<bool> captured;
        using (new NativeCallbackScope())
            captured = Task.Run(async () =>
            {
                await proceed.Task;
                return NativeCallbackScope.IsActive;
            });
        proceed.SetResult();
        Assert.That(await captured, Is.False);
        Assert.That(NativeCallbackScope.IsActive, Is.False);
    }
}
