using System.Reflection;
using System.Runtime.CompilerServices;
using System.Runtime.Loader;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;

namespace NPipeline.Tests.Common;

/// <summary>
///     Loads a second, collectible copy of a test assembly, as a plugin host would, and checks that it can be unloaded
///     after its code has run. Everything else, NPipeline included, is shared with the host, so a static cache entry
///     that mentions one of the plugin's types keeps the plugin loaded.
/// </summary>
public static class CollectiblePlugin
{
    /// <summary>
    ///     Invokes a public static method on the plugin's copy of <paramref name="type" />, unloads the plugin, and
    ///     returns whether it is gone.
    /// </summary>
    public static async Task<bool> UnloadsAfterAsync(Type type, string method, params object?[] arguments)
    {
        var loadContext = LoadInvokeAndUnload(type, method, arguments);

        for (var i = 0; i < 100 && loadContext.IsAlive; i++)
        {
            // System.Text.Json holds the members of the types it serialized last, and lets go of them only when it
            // builds another contract more than a second later.
            _ = new JsonSerializerOptions { TypeInfoResolver = new DefaultJsonTypeInfoResolver() }.GetTypeInfo(typeof(Version));

            GC.Collect();
            GC.WaitForPendingFinalizers();
            await Task.Delay(20).ConfigureAwait(false);
        }

        return !loadContext.IsAlive;
    }

    // Not inlined, so no local of the caller keeps the load context or the plugin's types alive.
    [MethodImpl(MethodImplOptions.NoInlining)]
    private static WeakReference LoadInvokeAndUnload(Type type, string method, object?[] arguments)
    {
        var loadContext = new PluginLoadContext(type.Assembly.Location);
        var plugin = loadContext.LoadFromAssemblyPath(type.Assembly.Location).GetType(type.FullName!, true)!;

        // Run on a thread of its own: the calling thread's execution context can otherwise hold the last async local.
        Exception? failure = null;

        var thread = new Thread(() =>
        {
            try
            {
                if (plugin.GetMethod(method)!.Invoke(null, arguments) is Task task)
                    task.GetAwaiter().GetResult();
            }
            catch (Exception ex)
            {
                failure = ex;
            }
        });

        thread.Start();
        thread.Join();

        if (failure is not null)
            throw new InvalidOperationException($"The plugin failed: {failure}");

        loadContext.Unload();
        return new WeakReference(loadContext);
    }

    private sealed class PluginLoadContext(string path) : AssemblyLoadContext("plugin", true)
    {
        protected override Assembly? Load(AssemblyName assemblyName) =>
            assemblyName.Name == Path.GetFileNameWithoutExtension(path)
                ? LoadFromAssemblyPath(path)
                : null;
    }
}
