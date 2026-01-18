using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace ConsumerSimulator.Models
{
    public class PipelineItem
    {
        public int SequenceNumber { get; }
        public DateTime CreatedAt { get; }

        public PipelineItem(int sequenceNumber)
        {
            SequenceNumber = sequenceNumber;
            CreatedAt = DateTime.Now;
        }

        public override string ToString()
        {
            return $"Item #{SequenceNumber} (created {CreatedAt:HH:mm:ss})";
        }
    }
}
