using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace ConsumerSimulator.Consumers
{
    public class ConsumerHandle
    {
        public int ConsumerId { get; set; }
        public CancellationTokenSource Cancellation { get; }
        public Task Task { get; }
        public int RestartCount { get; set; }

        public ConsumerHandle(
            int consumerId,
            CancellationTokenSource cancellation,
            Task task)
        {
            ConsumerId = consumerId;
            Cancellation = cancellation;
            Task = task;
        }
    }
}
