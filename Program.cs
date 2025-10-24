using System.Collections.Concurrent;
using Grpc.Health.V1;
using Grpc.Net.Client;

namespace host_health_checker;

internal static class Program
{
    private const int TimeoutSeconds = 10;

    private static async Task Main(string[] args)
    {
        if (args.Length < 2)
        {
            Console.WriteLine("Usage: host_health_checker <input-file> <output-file>");
            Console.WriteLine("  <input-file>: Text file with one hostname per line");
            Console.WriteLine("  <output-file>: CSV file path where results will be written");
            return;
        }

        var inputFilePath = args[0];
        var outputFilePath = args[1];

        await RunHealthChecks(new FileInfo(inputFilePath), new FileInfo(outputFilePath));
    }

    private static async Task RunHealthChecks(FileInfo inputFile, FileInfo outputFile)
    {
        if (!inputFile.Exists)
        {
            Console.WriteLine($"Error: Input file {inputFile.FullName} does not exist.");
            return;
        }

        var hostnames = (await File.ReadAllLinesAsync(inputFile.FullName))
            .Where(l => !string.IsNullOrWhiteSpace(l))
            .ToHashSet();

        var results = new ConcurrentBag<HealthCheckResult>();
            
        Console.WriteLine($"Checking {hostnames.Count} hosts...");

        await Parallel.ForEachAsync(hostnames, new ParallelOptions
            {
                MaxDegreeOfParallelism = 30
            }, 
            async (hostname, _) =>
        {
            Console.WriteLine($"[{hostname}] checking...");

            var result = await CheckHostHealthAsync(hostname);
            results.Add(result);
            Console.WriteLine($"[{hostname}] result is {result.Status}");
        });

        await WriteResultsToCsvAsync(results, outputFile.FullName);
        Console.WriteLine($"Results written to {outputFile.FullName}");
    }

    private static IEnumerable<string> GetAllPossibleHealthCheckUrlsForHost(string hostname)
    {
        yield return $"http://{hostname}/healthcheck";
        yield return $"https://{hostname}/healthcheck";
        yield return $"http://{hostname}:81/healthcheck";
        yield return $"http://{hostname}/health";
        yield return $"https://{hostname}/health";
        yield return $"http://{hostname}:81/health";
        yield return $"grpc:https://{hostname}:81";
        yield return $"grpc:https://{hostname}";
        yield return $"http://{hostname}/swagger";
        yield return $"http://{hostname}:81/swagger";
        yield return $"https://{hostname}/index.html";
    }

    private static async Task<HealthCheckResult> CheckHostHealthAsync(string hostname)
    {
        var result = new HealthCheckResult { Hostname = hostname };
            
        foreach (var url in GetAllPossibleHealthCheckUrlsForHost(hostname))
        {
            try
            {
                if (url.StartsWith("grpc:"))
                {
                    var handler = new HttpClientHandler
                    {
                        ServerCertificateCustomValidationCallback = HttpClientHandler.DangerousAcceptAnyServerCertificateValidator
                    };
                    using var channel = GrpcChannel.ForAddress(url.Replace("grpc:", string.Empty), new GrpcChannelOptions
                    {
                        HttpHandler = handler
                    });
                    var grpcClient = new Health.HealthClient(channel);
                    var request = new HealthCheckRequest { Service = "" };
                    var response = await grpcClient.CheckAsync(request, deadline: DateTime.UtcNow.AddSeconds(TimeoutSeconds));
                    result.StatusCode = 0;
                    result.ErrorMessage = $"{response.Status:G}";

                    if (response.Status == HealthCheckResponse.Types.ServingStatus.Serving)
                    {
                        result.Status = "OK";
                        result.EndpointUsed = url;
                        break;
                    }
                }
                else
                {
                    using var httpClient = new HttpClient();
                    httpClient.Timeout = TimeSpan.FromSeconds(TimeoutSeconds);
                    using var response = await httpClient.GetAsync(url);
                    result.StatusCode = (int)response.StatusCode;
                    result.ErrorMessage = response.ReasonPhrase;

                    if (response.IsSuccessStatusCode)
                    {
                        result.Status = "OK";
                        result.EndpointUsed = url;
                        break;
                    }
                }
            }
            catch (Exception e)
            {
                result.StatusCode = 0;
                result.ErrorMessage = e.Message;
            }
        }

        return result;
    }

    private static async Task WriteResultsToCsvAsync(ConcurrentBag<HealthCheckResult> results, string outputPath)
    {
        await File.WriteAllLinesAsync(outputPath, results
            .Select(result => string.Join(';', result.GetValues()))
            .Prepend("Hostname;Status;StatusCode;LastCheckedUtc;EndpointUsed;ErrorMessage"));
    }

    private class HealthCheckResult
    {
        public required string Hostname { get; init; }
        public string Status { get; set; } = "Failed";
        public int StatusCode { get; set; }
        private DateTimeOffset LastCheckedUtc { get; init; } = DateTimeOffset.UtcNow;
        public string? EndpointUsed { get; set; }
        public string? ErrorMessage { get; set; }

        public IEnumerable<string> GetValues()
        {
            yield return Hostname;
            yield return Status;
            yield return StatusCode.ToString();
            yield return LastCheckedUtc.ToString("O");
            yield return EndpointUsed ?? string.Empty;
            yield return ErrorMessage?.Replace(",", ";")?.Replace("\"", "'") ?? string.Empty;
        }
    }
}