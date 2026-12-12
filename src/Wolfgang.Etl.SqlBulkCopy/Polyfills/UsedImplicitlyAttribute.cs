// Source copy of JetBrains' [UsedImplicitly] annotation. ReSharper and InspectCode
// recognise it by its full name, JetBrains.Annotations.UsedImplicitlyAttribute, so
// the library needs no JetBrains.Annotations package. [Conditional] keeps it out of
// the compiled assembly: it exists only for the analysers. Compiled only where the
// UnconditionalSuppressMessageAttribute polyfill (its sole user) is compiled.
#if !NET5_0_OR_GREATER
using System;
using System.Diagnostics;

// ReSharper disable once CheckNamespace -- must match JetBrains' annotation namespace.
namespace JetBrains.Annotations;

/// <summary>
/// Marks a symbol as used even though no source in this assembly references it,
/// so InspectCode does not report it as unused.
/// </summary>
[AttributeUsage(AttributeTargets.All)]
[Conditional("JETBRAINS_ANNOTATIONS")]
internal sealed class UsedImplicitlyAttribute : Attribute
{
}
#endif
