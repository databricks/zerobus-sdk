using System.Reflection;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Databricks.Zerobus.Native;
using NUnit.Framework;

namespace Databricks.Zerobus.Tests;

[TestFixture]
public class NativeMethodsMarshalingTests
{
    private static readonly MethodInfo[] Imports = typeof(NativeMethods)
        .GetMethods(BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.Static | BindingFlags.DeclaredOnly)
        .Where(method => method.GetCustomAttribute<LibraryImportAttribute>() != null)
        .ToArray();

    [Test]
    public void Imports_UseCdeclAndUtf8Strings()
    {
        foreach (var method in Imports)
        {
            var conventions = method.GetCustomAttribute<UnmanagedCallConvAttribute>()?.CallConvs;
            Assert.That(conventions, Does.Contain(typeof(CallConvCdecl)), method.Name);
            if (method.GetParameters().Any(parameter => parameter.ParameterType == typeof(string)))
            {
                var import = method.GetCustomAttribute<LibraryImportAttribute>();
                Assert.That(import!.StringMarshalling, Is.EqualTo(StringMarshalling.Utf8), method.Name);
            }
        }
    }

    [Test]
    public void BoolReturningImports_MarshalResultAsOneByte()
    {
        var boolReturning = Imports
            .Where(method => method.ReturnType == typeof(bool))
            .ToArray();

        Assert.That(boolReturning.Select(method => method.Name),
            Does.Contain(nameof(NativeMethods.StreamIsClosed)));

        var missingU1 = boolReturning
            .Where(method => method.ReturnParameter.GetCustomAttribute<MarshalAsAttribute>()?.Value
                != UnmanagedType.U1)
            .Select(method => method.Name)
            .ToArray();

        Assert.That(missingU1, Is.Empty);
    }

    [Test]
    public void BoolParameters_MarshalAsOneByte()
    {
        var boolParameters = Imports
            .SelectMany(method => method.GetParameters()
                .Where(parameter => parameter.ParameterType == typeof(bool)
                    || parameter.ParameterType == typeof(bool).MakeByRefType())
                .Select(parameter => (Method: method, Parameter: parameter)))
            .ToArray();

        Assert.That(boolParameters.Select(pair => $"{pair.Method.Name}.{pair.Parameter.Name}"),
            Does.Contain($"{nameof(NativeMethods.SdkBuilderConnectionPerStream)}.enabled"));

        var offenders = boolParameters
            .Where(pair =>
            {
                var marshalAs = pair.Parameter.GetCustomAttribute<MarshalAsAttribute>();
                return marshalAs?.Value is not (UnmanagedType.U1 or UnmanagedType.I1);
            })
            .Select(pair => $"{pair.Method.Name}.{pair.Parameter.Name}")
            .ToArray();

        Assert.That(offenders, Is.Empty);
    }
}
