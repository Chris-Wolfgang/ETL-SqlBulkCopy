using System;
using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.Reflection;
// ReSharper disable once RedundantUsingDirective -- required on older TFMs
// (net5.0/net6.0) that lack xunit's global usings; InspectCode is TFM-blind.
using Xunit;

namespace Wolfgang.Etl.SqlBulkCopy.Tests.Unit;

/// <summary>
/// Pins which type <see cref="ColumnMap"/> uses to look up a source-generated getter or
/// enum converter. The Stryker run on main 1fa6c9c (issue #414) left these alive:
/// <c>ColumnMap.cs:254</c> (the three null-coalescing mutants of
/// <c>mappedType ?? propertyInfo.ReflectedType ?? propertyInfo.DeclaringType</c>) and
/// <c>ColumnMap.cs:276</c> (block removal of the generated-enum-converter branch). Each
/// test registers a sentinel under a type only it uses, so the global registries don't
/// leak into other tests.
/// </summary>
public class ColumnMapMutationHardeningTests
{
    private const int Sentinel = 999;



    // Kills ColumnMap.cs:254 "remove left" and "left to right": the PropertyInfo comes
    // from the BASE type, so ReflectedType and DeclaringType are both the base. Only the
    // mappedType argument names the derived type the getter is registered under.
    [Fact]
    public void Constructor_when_mappedType_differs_from_ReflectedType_looks_up_the_getter_under_mappedType()
    {
        var baseProperty = typeof(LookupBaseProbe).GetProperty(nameof(LookupBaseProbe.Value))!;
        Assert.Same(typeof(LookupBaseProbe), baseProperty.ReflectedType);

        GeneratedAccessorRegistry.Register
        (
            typeof(LookupDerivedProbe),
            nameof(LookupBaseProbe.Value),
            _ => Sentinel
        );

        var sut = new ColumnMap(baseProperty, ordinal: 0, mappedType: typeof(LookupDerivedProbe));

        // 7 would mean the lookup used the base type, missed, and compiled a getter.
        Assert.Equal(Sentinel, sut.GetValue(new LookupDerivedProbe { Value = 7 }));
    }



    // Kills ColumnMap.cs:254 "remove right": with no mappedType and no ReflectedType, the
    // lookup must still fall back to DeclaringType. Without it the lookup type is null and
    // the PropertyInfo (which has no getter) goes to the compiled-getter path, which throws.
    [Fact]
    public void Constructor_when_ReflectedType_is_null_looks_up_the_getter_under_DeclaringType()
    {
        GeneratedAccessorRegistry.Register
        (
            typeof(DeclaringTypeOnlyProbe),
            NullReflectedTypePropertyInfo.PropertyName,
            _ => Sentinel
        );

        var sut = new ColumnMap(new NullReflectedTypePropertyInfo(), ordinal: 0);

        Assert.Equal(Sentinel, sut.GetValue(new DeclaringTypeOnlyProbe()));
    }



    // Kills ColumnMap.cs:276 (block removal): a registered generated enum converter must
    // be used instead of the runtime-compiled one, which would return the underlying value 2.
    [Fact]
    public void Constructor_when_an_enum_converter_is_registered_uses_it()
    {
        GeneratedAccessorRegistry.RegisterEnumConverter(typeof(SentinelConverterProbeKind), _ => Sentinel);

        var property = typeof(EnumPropertyProbe).GetProperty(nameof(EnumPropertyProbe.Kind))!;
        var sut = new ColumnMap(property, ordinal: 0);

        var converter = Assert.IsType<Func<object, object>>(sut.EnumConverter);
        Assert.Equal(Sentinel, converter(SentinelConverterProbeKind.Only));
    }



    [Fact]
    public void NullReflectedTypePropertyInfo_reports_a_getterless_int_property_with_a_null_ReflectedType()
    {
        // Pins the fake's overrides so the null-ReflectedType test runs against an
        // otherwise ordinary-looking property.
        var fake = new NullReflectedTypePropertyInfo();

        fake.SetValue(null, 1, BindingFlags.Default, binder: null, index: null, culture: CultureInfo.InvariantCulture);

        Assert.Null(fake.ReflectedType);
        Assert.Same(typeof(DeclaringTypeOnlyProbe), fake.DeclaringType);
        Assert.Equal(NullReflectedTypePropertyInfo.PropertyName, fake.Name);
        Assert.Equal(typeof(int), fake.PropertyType);
        Assert.Equal(PropertyAttributes.None, fake.Attributes);
        Assert.True(fake.CanRead);
        Assert.False(fake.CanWrite);
        Assert.Empty(fake.GetAccessors(nonPublic: true));
        Assert.Null(fake.GetGetMethod(nonPublic: true));
        Assert.Null(fake.GetSetMethod(nonPublic: true));
        Assert.Empty(fake.GetIndexParameters());
        Assert.Null(fake.GetValue(null, BindingFlags.Default, binder: null, index: null, culture: CultureInfo.InvariantCulture));
        Assert.Empty(fake.GetCustomAttributes(inherit: true));
        Assert.Empty(fake.GetCustomAttributes(typeof(Attribute), inherit: true));
        Assert.False(fake.IsDefined(typeof(Attribute), inherit: true));
    }



    [ExcludeFromCodeCoverage]
    private class LookupBaseProbe
    {
        public int Value { get; init; }
    }



    [ExcludeFromCodeCoverage]
    private sealed class LookupDerivedProbe : LookupBaseProbe
    {
    }



    [ExcludeFromCodeCoverage]
    private sealed class DeclaringTypeOnlyProbe
    {
    }



    [ExcludeFromCodeCoverage]
    private sealed class EnumPropertyProbe
    {
        public SentinelConverterProbeKind Kind { get; init; }
    }



    private enum SentinelConverterProbeKind
    {
        Only = 2,
    }



    // A PropertyInfo whose ReflectedType is null, which no runtime PropertyInfo has. It
    // supplies the one value ColumnMap's DeclaringType fallback needs; the other
    // overrides satisfy the abstract base and are pinned by the test above.
    private sealed class NullReflectedTypePropertyInfo : PropertyInfo
    {
        public const string PropertyName = "Fake";

        public override Type? ReflectedType => null;
        public override Type DeclaringType => typeof(DeclaringTypeOnlyProbe);
        public override string Name => PropertyName;
        public override Type PropertyType => typeof(int);
        public override PropertyAttributes Attributes => PropertyAttributes.None;
        public override bool CanRead => true;
        public override bool CanWrite => false;
        public override MethodInfo[] GetAccessors(bool nonPublic) => Array.Empty<MethodInfo>();
        public override MethodInfo? GetGetMethod(bool nonPublic) => null;
        public override MethodInfo? GetSetMethod(bool nonPublic) => null;
        public override ParameterInfo[] GetIndexParameters() => Array.Empty<ParameterInfo>();
        public override object? GetValue(object? obj, BindingFlags invokeAttr, Binder? binder, object?[]? index, CultureInfo? culture) => null;
        public override void SetValue(object? obj, object? value, BindingFlags invokeAttr, Binder? binder, object?[]? index, CultureInfo? culture) { }
        public override object[] GetCustomAttributes(bool inherit) => Array.Empty<object>();
        public override object[] GetCustomAttributes(Type attributeType, bool inherit) => (object[])Array.CreateInstance(attributeType, 0);
        public override bool IsDefined(Type attributeType, bool inherit) => false;
    }
}
