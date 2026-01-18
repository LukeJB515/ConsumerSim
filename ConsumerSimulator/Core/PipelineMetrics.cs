using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace ConsumerSimulator.Core
{
    public class PipelineMetrics
    {
        private long _produced;
        private long _consumed;

        public long Produced => Interlocked.Read(ref _produced);
        public long Consumed => Interlocked.Read(ref _consumed);

        public long InFlight => Produced - Consumed;

        public void IncrementProduced() => Interlocked.Increment(ref _produced);

        public void IncrementConsumed() => Interlocked.Increment(ref _consumed);
    }
}
