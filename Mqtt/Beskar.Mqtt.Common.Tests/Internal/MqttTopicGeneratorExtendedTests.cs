using System.Text;
using Beskar.Memory.Writers;
using Beskar.Mqtt.Common.Generators;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;

public partial class GlobalNamespaceTopicMatcher
{
   [GeneratedMqttTopic("global/{tenant}/events/{id:int}")]
   public static partial bool TryParseGlobal(ReadOnlySpan<char> topic, out string tenant, out int id);

   [GeneratedMqttTopic("global/{tenant}/events/{id:int}")]
   public static partial string FormatGlobal(string tenant, int id);
}

namespace Beskar.Mqtt.Common.Tests.Internal
{
   public enum DeviceModeEnum
   {
      Idle,
      Active,
      Fault
   }

   public partial class OuterTopicContainer
   {
      public partial struct InnerTopicMatcher
      {
         [GeneratedMqttTopic("nested/{zone}/devices/{deviceId:int}")]
         public static partial bool TryParseNested(ReadOnlySpan<char> topic, out ReadOnlySpan<char> zone, out int deviceId);

         [GeneratedMqttTopic("nested/{zone}/devices/{deviceId:int}")]
         public static partial string FormatNested(string zone, int deviceId);
      }
   }

   public partial record RecordTopicMatcher
   {
      [GeneratedMqttTopic("records/{category}/{mode}")]
      public static partial bool TryParseRecord(ReadOnlySpan<byte> topic, out ReadOnlySpan<byte> category, out DeviceModeEnum mode);

      [GeneratedMqttTopic("records/{category}/{mode}")]
      public static partial bool TryFormatRecordBytes(Span<byte> destination, string category, DeviceModeEnum mode, out int bytesWritten);
   }

   public sealed partial class MqttTopicGeneratorExtendedTests
   {
      private static readonly Lazy<Type> GeneratorType = new(() =>
      {
         var generatorPath = Path.Combine(AppContext.BaseDirectory, "Beskar.Mqtt.Common.Generators.dll");
         var assembly = System.Reflection.Assembly.LoadFrom(generatorPath);
         return assembly.GetType("Beskar.Mqtt.Common.Generators.MqttTopicGenerator", throwOnError: true)!;
      });

      private static ISourceGenerator CreateTopicGenerator()
      {
         var instance = Activator.CreateInstance(GeneratorType.Value)!;
         return instance switch
         {
            ISourceGenerator sg => sg,
            IIncrementalGenerator ig => ig.AsSourceGenerator(),
            _ => throw new InvalidOperationException("Loaded MqttTopicGenerator does not implement a Roslyn generator interface.")
         };
      }

      private static (Compilation OutputCompilation, GeneratorDriverRunResult RunResult) RunGenerator(string source)
      {
         var syntaxTree = CSharpSyntaxTree.ParseText(source);

         var referencePaths = AppDomain.CurrentDomain.GetAssemblies()
            .Where(static a => !a.IsDynamic && !string.IsNullOrEmpty(a.Location) &&
               !string.Equals(a.GetName().Name, "Beskar.Mqtt.Common.Generators", StringComparison.OrdinalIgnoreCase))
            .Select(static a => a.Location)
            .Append(typeof(GeneratedMqttTopicAttribute).Assembly.Location)
            .Append(typeof(ByteWriter).Assembly.Location)
            .Distinct(StringComparer.OrdinalIgnoreCase);

         var references = referencePaths
            .Select(static path => (MetadataReference)MetadataReference.CreateFromFile(path))
            .ToArray();

         var compilation = CSharpCompilation.Create(
            assemblyName: "TopicGeneratorExtendedTestAssembly",
            syntaxTrees: [syntaxTree],
            references: references,
            options: new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));

         var driver = CSharpGeneratorDriver.Create(CreateTopicGenerator());
         driver = (CSharpGeneratorDriver)driver.RunGeneratorsAndUpdateCompilation(
            compilation,
            out var outputCompilation,
            out _);

         return (outputCompilation, driver.GetRunResult());
      }

      [GeneratedMqttTopic("devices/{id}/sensors/{sensor}")]
      public static partial string FormatDevice(int id, string sensor);

      [GeneratedMqttTopic("bytes/{rawSegment}/text/{charSegment}/mode/{mode}")]
      public static partial bool TryParseByteBranches(
         ReadOnlySpan<byte> topic,
         out ReadOnlySpan<byte> rawSegment,
         out ReadOnlySpan<char> charSegment,
         out DeviceModeEnum mode);

      [GeneratedMqttTopic("chars/{utf8Segment}/id/{deviceId:int}")]
      public static partial bool TryParseCharToByteAndTyped(
         ReadOnlySpan<char> topic,
         out ReadOnlySpan<byte> utf8Segment,
         out int deviceId);

      [GeneratedMqttTopic("devices/{ignoredMiddle}/sensors/{sensorId:int}/{ignoredEnd}")]
      public static partial bool TryParseUnmatchedPlaceholders(
         ReadOnlySpan<char> topic,
         out int sensorId);

      [GeneratedMqttTopic("devices/{ignoredMiddle}/sensors/{sensorId:int}/{ignoredEnd}")]
      public static partial bool TryParseUnmatchedPlaceholdersBytes(
         ReadOnlySpan<byte> topic,
         out int sensorId);

      [GeneratedMqttTopic("enum-fmt/{deviceId:int}/{mode}")]
      public static partial bool TryFormatEnumToBytes(
         Span<byte> destination,
         int deviceId,
         DeviceModeEnum mode,
         out int bytesWritten);

      [Test]
      [Arguments("class")]
      [Arguments("struct")]
      public async Task Generator_NonPartialContainingType_ShouldReportMQTTGEN001(string typeKind)
      {
         var source = $$"""
            using System;
            using Beskar.Mqtt.Common.Generators;

            namespace TestDiag;

            public {{typeKind}} NonPartialContainer
            {
               [GeneratedMqttTopic("sensors/temp")]
               public static partial bool IsMatch(ReadOnlySpan<char> topic);
            }
            """;

         var (_, runResult) = RunGenerator(source);
         var diagnosticIds = runResult.Diagnostics.Select(static d => d.Id).ToArray();
         await Assert.That(diagnosticIds).Contains("MQTTGEN001");
      }

      [Test]
      [Arguments("sensors/#/temp")]
      [Arguments("sensors/a#")]
      public async Task Generator_InvalidMultiLevelWildcard_ShouldReportMQTTGEN002(string pattern)
      {
         var source = $$"""
            using System;
            using Beskar.Mqtt.Common.Generators;

            namespace TestDiag;

            public partial class InvalidHashMatcher
            {
               [GeneratedMqttTopic("{{pattern}}")]
               public static partial bool IsMatch(ReadOnlySpan<char> topic);
            }
            """;

         var (_, runResult) = RunGenerator(source);
         var diagnosticIds = runResult.Diagnostics.Select(static d => d.Id).ToArray();
         await Assert.That(diagnosticIds).Contains("MQTTGEN002");
      }

      [Test]
      [Arguments("sensors/a+b/temp")]
      [Arguments("sensors/+a")]
      public async Task Generator_InvalidSingleLevelWildcard_ShouldReportMQTTGEN003(string pattern)
      {
         var source = $$"""
            using System;
            using Beskar.Mqtt.Common.Generators;

            namespace TestDiag;

            public partial class InvalidPlusMatcher
            {
               [GeneratedMqttTopic("{{pattern}}")]
               public static partial bool IsMatch(ReadOnlySpan<char> topic);
            }
            """;

         var (_, runResult) = RunGenerator(source);
         var diagnosticIds = runResult.Diagnostics.Select(static d => d.Id).ToArray();
         await Assert.That(diagnosticIds).Contains("MQTTGEN003");
      }

      [Test]
      [Arguments("")]
      [Arguments("sensors/{}/temp")]
      [Arguments("sensors/{:int}/temp")]
      [Arguments("sensors/{a{b}}/temp")]
      [Arguments("sensors/id}/temp")]
      public async Task Generator_MalformedPatternOrMissingParameterName_ShouldReportMQTTGEN004(string pattern)
      {
         var source = $$"""
            using System;
            using Beskar.Mqtt.Common.Generators;

            namespace TestDiag;

            public partial class InvalidPatternMatcher
            {
               [GeneratedMqttTopic("{{pattern}}")]
               public static partial bool IsMatch(ReadOnlySpan<char> topic);
            }
            """;

         var (_, runResult) = RunGenerator(source);
         var diagnosticIds = runResult.Diagnostics.Select(static d => d.Id).ToArray();
         await Assert.That(diagnosticIds).Contains("MQTTGEN004");
      }

      [Test]
      public async Task Generator_ContainerShapesAndBranches_ShouldCompileWithZeroErrorsInRoslyn()
      {
         const string source = """
            using System;
            using Beskar.Mqtt.Common.Generators;

            public partial class GlobalTopic
            {
               [GeneratedMqttTopic("global/{id:int}")]
               public static partial bool TryParse(ReadOnlySpan<char> topic, out int id);

               [GeneratedMqttTopic("global/{id:int}")]
               public static partial string Format(int id);
            }

            namespace ShapeTests
            {
               public enum Mode { A, B }

               public partial class Outer
               {
                  public partial struct Inner
                  {
                     [GeneratedMqttTopic("nested/{ignored}/{id:int}")]
                     public static partial bool TryParse(ReadOnlySpan<char> topic, out int id);
                  }
               }

               public partial record RecordContainer
               {
                  [GeneratedMqttTopic("rec/{raw}/{text}/{mode}")]
                  public static partial bool TryParseBytes(
                     ReadOnlySpan<byte> topic,
                     out ReadOnlySpan<byte> raw,
                     out ReadOnlySpan<char> text,
                     out Mode mode);

                  [GeneratedMqttTopic("rec/{raw}/{mode}")]
                  public static partial bool TryParseChars(
                     ReadOnlySpan<char> topic,
                     out ReadOnlySpan<byte> raw,
                     out Mode mode);

                  [GeneratedMqttTopic("rec/{id:int}/{mode}")]
                  public static partial bool TryFormatBytes(
                     Span<byte> destination,
                     int id,
                     Mode mode,
                     out int bytesWritten);
               }
            }
            """;

         var (outputCompilation, runResult) = RunGenerator(source);
         var allErrors = runResult.Diagnostics
            .Concat(outputCompilation.GetDiagnostics())
            .Where(static d => d.Severity == DiagnosticSeverity.Error)
            .ToArray();

         await Assert.That(allErrors).IsEmpty();
      }

      [Test]
      public async Task RuntimeExecution_NestedRecordAndGlobalNamespaceGeneratedMethods_ShouldWorkCorrectly()
      {
         // Global namespace
         var globalOk = GlobalNamespaceTopicMatcher.TryParseGlobal("global/acme/events/77", out var tenant, out var globalId);
         await Assert.That(globalOk).IsTrue();
         await Assert.That(tenant).IsEqualTo("acme");
         await Assert.That(globalId).IsEqualTo(77);
         await Assert.That(GlobalNamespaceTopicMatcher.FormatGlobal("acme", 77)).IsEqualTo("global/acme/events/77");

         // Nested partial class -> partial struct
         var nestedOk = OuterTopicContainer.InnerTopicMatcher.TryParseNested("nested/eu-1/devices/501", out var zone, out var nestedId);
         var zoneStr = zone.ToString();
         await Assert.That(nestedOk).IsTrue();
         await Assert.That(zoneStr).IsEqualTo("eu-1");
         await Assert.That(nestedId).IsEqualTo(501);
         await Assert.That(OuterTopicContainer.InnerTopicMatcher.FormatNested("eu-1", 501)).IsEqualTo("nested/eu-1/devices/501");

         // Partial record
         var recordOk = RecordTopicMatcher.TryParseRecord("records/telemetry/Active"u8, out var category, out var mode);
         var categoryStr = Encoding.UTF8.GetString(category);
         await Assert.That(recordOk).IsTrue();
         await Assert.That(categoryStr).IsEqualTo("telemetry");
         await Assert.That(mode).IsEqualTo(DeviceModeEnum.Active);

         var recordBadEnum = RecordTopicMatcher.TryParseRecord("records/telemetry/NotAnEnum"u8, out _, out _);
         await Assert.That(recordBadEnum).IsFalse();

         Span<byte> recBuf = stackalloc byte[64];
         var fmtOk = RecordTopicMatcher.TryFormatRecordBytes(recBuf, "telemetry", DeviceModeEnum.Fault, out var written);
         var recFormatted = Encoding.UTF8.GetString(recBuf[..written]);
         await Assert.That(fmtOk).IsTrue();
         await Assert.That(recFormatted).IsEqualTo("records/telemetry/Fault");

         var recBytesHelper = RecordTopicMatcher.FormatRecordBytesToBytes("telemetry", DeviceModeEnum.Idle);
         await Assert.That(Encoding.UTF8.GetString(recBytesHelper)).IsEqualTo("records/telemetry/Idle");
      }

      [Test]
      public async Task RuntimeExecution_StringFormatterByteCharBranchesUnmatchedPlaceholdersAndEnumFormat_ShouldWorkCorrectly()
      {
         // String-returning formatter
         await Assert.That(FormatDevice(42, "temp")).IsEqualTo("devices/42/sensors/temp");

         // ReadOnlySpan<byte> -> out ReadOnlySpan<byte>, out ReadOnlySpan<char>, out DeviceModeEnum
         var byteOk = TryParseByteBranches("bytes/raw-ä/text/hello-ö/mode/Active"u8, out var rawSeg, out var charSeg, out var mode);
         var rawSegStr = Encoding.UTF8.GetString(rawSeg);
         var charSegStr = charSeg.ToString();
         await Assert.That(byteOk).IsTrue();
         await Assert.That(rawSegStr).IsEqualTo("raw-ä");
         await Assert.That(charSegStr).IsEqualTo("hello-ö");
         await Assert.That(mode).IsEqualTo(DeviceModeEnum.Active);

         var byteBadEnum = TryParseByteBranches("bytes/raw/text/hello/mode/InvalidMode"u8, out _, out _, out _);
         await Assert.That(byteBadEnum).IsFalse();

         // ReadOnlySpan<char> -> out ReadOnlySpan<byte> + typed placeholder {deviceId:int}
         var charOk = TryParseCharToByteAndTyped("chars/utf8-ü/id/1234", out var utf8Seg, out var devId);
         var utf8SegStr = Encoding.UTF8.GetString(utf8Seg);
         await Assert.That(charOk).IsTrue();
         await Assert.That(utf8SegStr).IsEqualTo("utf8-ü");
         await Assert.That(devId).IsEqualTo(1234);

         var charBadInt = TryParseCharToByteAndTyped("chars/utf8/id/notanint", out _, out _);
         await Assert.That(charBadInt).IsFalse();

         // Unmatched dynamic placeholders (middle + end) for both char and byte spans
         var unmatchedCharOk = TryParseUnmatchedPlaceholders("devices/any-tenant/sensors/88/tail", out var sId1);
         await Assert.That(unmatchedCharOk).IsTrue();
         await Assert.That(sId1).IsEqualTo(88);
         await Assert.That(TryParseUnmatchedPlaceholders("devices//sensors/88/tail", out _)).IsFalse();
         await Assert.That(TryParseUnmatchedPlaceholders("devices/any/sensors/88/", out _)).IsFalse();
         await Assert.That(TryParseUnmatchedPlaceholders("devices/any/sensors/88/a/b", out _)).IsFalse();

         var unmatchedByteOk = TryParseUnmatchedPlaceholdersBytes("devices/any-tenant/sensors/99/tail"u8, out var sId2);
         await Assert.That(unmatchedByteOk).IsTrue();
         await Assert.That(sId2).IsEqualTo(99);
         await Assert.That(TryParseUnmatchedPlaceholdersBytes("devices/any/sensors/99/"u8, out _)).IsFalse();

         // TryFormat & Format*ToBytes with Enum
         Span<byte> enumBuf = stackalloc byte[64];
         var enumFmtOk = TryFormatEnumToBytes(enumBuf, 7, DeviceModeEnum.Fault, out var enumWritten);
         var enumFmtStr = Encoding.UTF8.GetString(enumBuf[..enumWritten]);
         await Assert.That(enumFmtOk).IsTrue();
         await Assert.That(enumFmtStr).IsEqualTo("enum-fmt/7/Fault");

         // Buffer too small for enum UTF-8 bytes returns false without throwing
         Span<byte> tinyEnumBuf = stackalloc byte[12];
         var tinyOk = TryFormatEnumToBytes(tinyEnumBuf, 7, DeviceModeEnum.Fault, out var tinyWritten);
         await Assert.That(tinyOk).IsFalse();
         await Assert.That(tinyWritten).IsEqualTo(0);

         var enumBytes = FormatEnumToBytesToBytes(7, DeviceModeEnum.Active);
         await Assert.That(Encoding.UTF8.GetString(enumBytes)).IsEqualTo("enum-fmt/7/Active");
         await Assert.That(FormatEnumToBytes(7, DeviceModeEnum.Idle)).IsEqualTo("enum-fmt/7/Idle");
      }
   }
}
