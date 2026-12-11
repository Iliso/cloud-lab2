using SPS.Abstractions;

namespace SPS.Student;

public sealed class IlisoSystemPolicy : ISystemPolicy
{
    public IRequestPolicy RpcPolicy { get; } = new AdaptiveRpcPolicy();

  
    //CACHE STRATEGY 
    public CacheReadDecision OnCacheRead(CacheReadContext context, Random random)
    {
        // Metadata или Preview
        var entry = context.Entry;

        
        if (entry != null && entry.ExpiresAt > context.Now)
        {
            var age = context.Now - entry.SourceObservedAt;
            
            if (age + TimeSpan.FromMilliseconds(30) <= context.Request.MaxDataAge)
                return CacheReadDecision.ServeCached();
        }

        
        if (context.PendingFetches.Count > 0)
        {
            FetchInfo best = context.PendingFetches[0];
            for (int i = 1; i < context.PendingFetches.Count; i++)
                if (context.PendingFetches[i].WaitingCustomers > best.WaitingCustomers)
                    best = context.PendingFetches[i];
            return CacheReadDecision.JoinFetch(best.Id);
        }

        return CacheReadDecision.StartFetch();
    }

    public CacheWriteDecision OnCacheFill(CacheFillContext context, Random random)
    {
        var value = context.Value;

        
        var ttl = IsPreview(value.Key)
            ? TimeSpan.FromSeconds(6)
            : TimeSpan.FromSeconds(2.5);

        long used = 0;
        var others = new List<CacheEntryInfo>();
        foreach (var e in context.Entries)
        {
            if (e.Key == value.Key) continue;
            others.Add(e);
            used += e.SizeBytes;
        }

        var evictions = new List<string>();
        if (used + value.SizeBytes > context.CapacityBytes)
        {
           
            others.Sort((a, b) => a.SourceObservedAt.CompareTo(b.SourceObservedAt));
            foreach (var e in others)
            {
                evictions.Add(e.Key);
                used -= e.SizeBytes;
                if (used + value.SizeBytes <= context.CapacityBytes) break;
            }
        }

        return CacheWriteDecision.Retain(ttl, evictions.ToArray());
    }

    private static bool IsPreview(string key) => key.StartsWith("Preview:", StringComparison.Ordinal); //preview or not



    //API USAGE 
    public EndpointSelectionDecision? SelectEndpoint(RoutingContext context, Random random)
    {
        if (context.Endpoints.Count == 0) return null;

      
        EndpointInfo best = context.Endpoints[0];
        for (int i = 1; i < context.Endpoints.Count; i++)
        {
            var e = context.Endpoints[i];
            int loadE = e.OutstandingCalls + e.AssignedJobs;
            int loadB = best.OutstandingCalls + best.AssignedJobs;
            if (loadE < loadB || (loadE == loadB && e.Id < best.Id)) best = e;
        }
        return EndpointSelectionDecision.Assign(best.Id);
    }

    public EndpointDecision ReviewEndpoint(EndpointContext context, Random random)
    {
        var ep = context.Endpoint;
        var results = context.RecentResults;

        int trailingFailures = 0;
        for (int i = results.Count - 1; i >= 0; i--)
        {
            if (results[i].Outcome == RequestOutcome.Success) break;
            trailingFailures++;
            if (trailingFailures >= 3) break;
        }

       
        if (results.Count > 0 && results[^1].Outcome == RequestOutcome.Success
            && ep.Mode != EndpointMode.AllowTraffic)
            return EndpointDecision.Allow();

        
        if (trailingFailures >= 2) return EndpointDecision.Probe();

        
        if (ep.Mode == EndpointMode.BlockTraffic)
        {
            bool recentProbe = results.Count > 0 && context.Now - results[^1].Time < TimeSpan.FromSeconds(1);
            if (!recentProbe) return EndpointDecision.Probe();
        }

        return EndpointDecision.Allow();
    }



    // JOBS
    public JobAssignmentDecision? SelectJobAssignment(JobSchedulingContext context, Random random)
    {
        if (context.QueuedJobs.Count == 0 || context.AvailableWorkers.Count == 0) return null;

        JobInfo? best = null;
        double bestScore = double.NegativeInfinity;
        JobInfo? worst = null;
        double worstScore = double.PositiveInfinity;

        foreach (var j in context.QueuedJobs)
        {
     
            double work = Math.Max(.25, j.Request.EstimatedWorkSeconds);
            double score = (double)j.Request.Revenue / work;

           
            var age = context.Now - j.Request.CreatedAt;
            if (age + TimeSpan.FromSeconds(work * 1.6) > TimeSpan.FromSeconds(24))
            {
                
                if (score < worstScore) { worstScore = score; worst = j; }
                continue;
            }

            if (score > bestScore ||
                (score == bestScore && best != null && j.QueuedAt < best.QueuedAt))
            { bestScore = score; best = j; }
        }

        if (best == null)
            return worst == null ? null : JobAssignmentDecision.Reject(worst.Id);

        
        EndpointInfo worker = context.AvailableWorkers[0];
        for (int i = 1; i < context.AvailableWorkers.Count; i++)
        {
            var w = context.AvailableWorkers[i];
            if (w.AssignedJobs < worker.AssignedJobs ||
                (w.AssignedJobs == worker.AssignedJobs && w.Speed > worker.Speed)) worker = w;
        }

        return JobAssignmentDecision.Assign(best.Id, worker.Id);
    }

    public JobRecoveryDecision ReviewJob(JobRecoveryContext context, Random random)
    {
        var job = context.Job;

        
        if (job.LastHeartbeat is { } hb)
        {
            if (context.Now - hb > TimeSpan.FromSeconds(2))
                return JobRecoveryDecision.RequeueAfter(TimeSpan.FromMilliseconds(500));
        }
        else if (job.AssignedAt is { } at && context.Now - at > TimeSpan.FromSeconds(4))
        {
            
            return JobRecoveryDecision.RequeueAfter(TimeSpan.FromMilliseconds(500));
        }

        return JobRecoveryDecision.KeepWaiting();
    }



    // CAPACITY
    public CapacityPlan ReviewCapacity(CapacityContext context, Random random)
    {
        var s = context.Settings;

        
        int pending = context.PendingCalls;
        int apis = pending > 26 ? 3 : 2;
        if (apis > s.MaximumApis) apis = s.MaximumApis;

    
        int maxByUnits = (s.ComputeUnitLimit - apis * s.Api.ComputeUnits) / s.Worker.ComputeUnits;
        int workersTarget = Math.Min(s.MaximumWorkers, Math.Max(2, maxByUnits));

        
        int allocated = 0;
        foreach (var inst in context.Instances) if (inst.Role == InstanceRole.Worker) allocated++;

        int queued = context.QueuedJobs.Count;
        int workers = workersTarget;

        if (queued == 0 && context.PendingCalls < 4)
        {
            workers = Math.Max(2, workersTarget - 1);
        }

        if (workers < allocated && queued > 0) workers = allocated;
        if (workers > s.MaximumWorkers) workers = s.MaximumWorkers;

        while (workers > 1 && apis * s.Api.ComputeUnits + workers * s.Worker.ComputeUnits > s.ComputeUnitLimit)
            workers--;

        return new CapacityPlan(apis, workers);
    }

    public TimeSpan? GetProcessingBudget(RequestInfo request, Random random) => request.Kind switch
    {
        RequestKind.Metadata => TimeSpan.FromSeconds(1.6),
        RequestKind.Preview => TimeSpan.FromSeconds(3.2),
        _ => TimeSpan.FromSeconds(62)
    };

    public void Observe(SystemObservation observation) { }

    
    
    private sealed class AdaptiveRpcPolicy : IRequestPolicy
    {
        private const int Window = 200;
        private const double SafetyFactor = 3.0;
        private const double StartTimeoutMs = 400;
        private const double MaxTimeoutMs = 20000;

        private readonly double[] samples = new double[Window];
        private int count;
        private int next;
        private double grow = 1.0;
        private int recentTimeouts;
        private int recentTotal;

        public TimeSpan GetTimeout(RequestContext context, Random random)
        {
            double ms = BaseTimeout() * grow;
            ms *= 0.9 + random.NextDouble() * 0.2;
            return TimeSpan.FromMilliseconds(Math.Clamp(ms, 40, MaxTimeoutMs));
        }

        public RetryDecision OnResult(RequestObservation observation, Random random)
        {
            recentTotal = Math.Min(recentTotal + 1, 64);
            if (observation.Outcome == RequestOutcome.Timeout) recentTimeouts++;
            if (recentTotal == 64) { recentTotal = 32; recentTimeouts /= 2; }

            if (observation.Outcome == RequestOutcome.Success)
            {
                samples[next] = observation.Elapsed.TotalMilliseconds;
                next = (next + 1) % Window;
                if (count < Window) count++;
                grow = Math.Max(1.0, grow * 0.995);
                return RetryDecision.NoRetry();
            }

            bool overloaded = recentTotal > 0 && (double)recentTimeouts / recentTotal > 0.25;
            if (overloaded)
            {
                grow = Math.Min(grow * 2, 25);
                return RetryDecision.NoRetry();
            }

            if (observation.Attempt >= 2) return RetryDecision.NoRetry();

            double delay = Math.Min(BaseTimeout() * grow * 0.5, 1500) * (0.7 + random.NextDouble() * 0.6);
            return RetryDecision.RetryAfter(TimeSpan.FromMilliseconds(delay));
        }

        private double BaseTimeout()
        {
            if (count < 8) return StartTimeoutMs;
            var copy = new double[count];
            Array.Copy(samples, copy, count);
            Array.Sort(copy);
            double p90 = copy[(int)(count * 0.9)];
            return Math.Clamp(p90 * SafetyFactor, 40, MaxTimeoutMs);
        }
    }
}
