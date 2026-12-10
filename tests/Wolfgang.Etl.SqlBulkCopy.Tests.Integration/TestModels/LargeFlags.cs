namespace Wolfgang.Etl.SqlBulkCopy.Tests.Integration.TestModels;

/// <summary>A <see cref="long"/>-backed enum with a value above <see cref="int.MaxValue"/>.</summary>
public enum LargeFlags : long
{
    None = 0,
    Big = 1L << 40,
}
