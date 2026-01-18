using ConsumerSimulator.Consumers;
using ConsumerSimulator.Core;
using ConsumerSimulator.Models;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;

namespace ConsumerSimulator
{
    public class AppController
    {        
        //private readonly Queue<PipelineItem> _queue = new();
        //private readonly object _lock = new();

        private CancellationTokenSource? _cts;        
        private int _sequence;
        private Channel<PipelineItem>? _channel;
        
        private Task? _producerTask;

        private int _consumerCount = 1;

        public int ConsumerCount => _consumerCount;

        private readonly List<ConsumerHandle> _consumers = new();

        private int? _failAfterItems = null;

        private readonly PipelineMetrics _metrics = new();

        public PipelineMetrics Metrics => _metrics;

        private PipelineMode _mode = PipelineMode.Channel;

        public PipelineMode Mode => _mode;

        //code that relates to the PipelineState enum
        private PipelineState _state = PipelineState.Stopped;
        public PipelineState State => _state;

        public bool IsRunning => _state == PipelineState.Running;

        //public bool IsRunning =>
        //_producerTask != null && !_producerTask.IsCompleted;

        public void SetConsumerFailureAfter(int? itemCount)
        {
            if (IsRunning)
            {
                Console.WriteLine("Cannot change failure settings while pipeline is running.");
                return;
            }

            _failAfterItems = itemCount;

            if (itemCount == null)
                Console.WriteLine("Consumer failures disabled.");
            else
                Console.WriteLine($"Consumers will fail after {itemCount} items.");
        }

        //code not related to the PipelineState enum is commented out, new code will be identified
        public void Start()
        {
            //if (IsRunning)
            //{
            //    Console.WriteLine("Pipeline is already running.");
            //    return;
            //}  //conflicts with the _state logic

            //new code
            if (_state != PipelineState.Stopped)
            {
                Console.WriteLine($"Cannot start while {_state}.");
                return;
            }

            //_state line is newly added code associated with the PipelineState enum
            _state = PipelineState.Starting;
            //leave the _cts, which is independent of the PipelineState enum
            _cts = new CancellationTokenSource();

            //if (_mode == PipelineMode.Channel)
            //{
            //    StartChannelPipeline();
            //}
            //else
            //{
            //    StartAsyncEnumerablePipeline();
            //}
            //new code is below
            if (_mode == PipelineMode.Channel)
                StartChannelPipeline();
            else
                StartAsyncEnumerablePipeline();

            _state = PipelineState.Running;
        }
        //last working code is commented out, new code will be identified
        public async Task StopAsync()
        {
            //if (!IsRunning)
            //{
            //    Console.WriteLine("Pipeline is not running.");
            //    return;
            //}
            //new code related to the State enum
            if (_state == PipelineState.Stopped)
            {
                Console.WriteLine("Pipeline is already stopped.");
                return;
            }

            _state = PipelineState.Stopping;

            //the code immediately below is from before the State enum
            _cts!.Cancel();
            _channel?.Writer.TryComplete();
            //code immediately below is associated with the state enum
            var tasks = new List<Task>();
            foreach (var consumer in _consumers)
            {
                consumer.Cancellation.Cancel();
                tasks.Add(consumer.Task);
            }

            try
            {
                //var tasks = new List<Task>();
                //if (_producerTask != null)
                //    tasks.Add(_producerTask);

                //foreach (var consumer in _consumers)
                //{
                //    consumer.Cancellation.Cancel();
                //    tasks.Add(consumer.Task);
                //}
                //_consumers.Clear();
                await Task.WhenAll(tasks);
            }
            catch (OperationCanceledException)
            {
                //deliberately empty
            }
            finally
            {
                _cts.Dispose();
                _cts = null;
                _producerTask = null;
                //_consumerTask = null;                
                _consumers.Clear();
                _channel = null;
                //new code immediately below
                _state = PipelineState.Stopped;
            }

            Console.WriteLine("Pipeline stopped.");
        }

        private void StartChannelPipeline()
        {
            _channel = Channel.CreateBounded<PipelineItem>(
                new BoundedChannelOptions(5)
                {
                    FullMode = BoundedChannelFullMode.Wait
                });

            _producerTask = RunProducerAsync(_channel.Writer, _cts!.Token);

            _consumers.Clear();
            for (int i = 1; i <= _consumerCount; i++)
            {
                var handle = StartConsumer(i);
                _consumers.Add(handle);
            }

            Console.WriteLine($"Channel pipeline started with {_consumerCount} consumers.");
        }

        private ConsumerHandle StartConsumer(int consumerId)
        {
            if (_cts == null)
                throw new InvalidOperationException(
                    "Cannot start consumer: pipeline is not running.");

            if (_channel == null)
                throw new InvalidOperationException(
                    "Cannot start consumer: channel is not initialized.");

            var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(_cts!.Token);

            var task = RunSupervisedConsumerAsync(
                consumerId,
                _channel!.Reader,
                linkedCts.Token);

            return new ConsumerHandle(consumerId, linkedCts, task);
        }

        private void StartAsyncEnumerablePipeline()
        {
            _producerTask = RunAsyncEnumerableConsumerAsync(_cts!.Token);

            Console.WriteLine("AsyncEnumerable pipeline started (single consumer).");
        }

        private async Task RunProducerAsync(
            ChannelWriter<PipelineItem> writer,
            CancellationToken ct)
        {
            while (!ct.IsCancellationRequested)
            {
                var item = new PipelineItem(++_sequence);

                _metrics.IncrementProduced();
                Console.WriteLine($"[Producing] {item} | InFlight: {_metrics.InFlight}");

                await Task.Delay(300, ct);
            }
        }

        private async Task RunConsumerAsync(
            int consumerId,
            ChannelReader<PipelineItem> reader,
            CancellationToken ct)
        {
            int processed = 0;

            await foreach (var item in reader.ReadAllAsync(ct))
            {
                processed++;

                _metrics.IncrementConsumed();
                Console.WriteLine(
                    $"    [Consumer {consumerId}] Consumed {item} | InFlight: {_metrics.InFlight}");

                await Task.Delay(1500, ct);
            }

            await foreach (var item in reader.ReadAllAsync(ct));

        }

        public void SetConsumerCount(int newCount)
        {
            if (_mode != PipelineMode.Channel)
            {
                Console.WriteLine("Consumer scaling only applies to Channel mode.");
                return;
            }

            if (!IsRunning)
            {
                _consumerCount = newCount;
                Console.WriteLine($"Consumer count set to {_consumerCount}.");
                return;
            }

            if (_cts == null || _channel == null)
            {
                Console.WriteLine(
                    "Pipeline is not in a valid running state.");
                return;
            }

            if (newCount == _consumers.Count)
            {
                Console.WriteLine("Consumer count unchanged.");
                return;
            }

            if (newCount > _consumers.Count)
            {
                ScaleUp(newCount);
            }
            else
            {
                ScaleDown(newCount);
            }
        }

        private void ScaleUp(int newCount)
        {
            int current = _consumers.Count;

            for (int i = current + 1; i <= newCount; i++)
            {
                var handle = StartConsumer(i);
                _consumers.Add(handle);

                Console.WriteLine($"Consumer {i} added.");
            }
        }

        private void ScaleDown(int newCount)
        {
            int toRemove = _consumers.Count - newCount;

            for (int i = 0; i < toRemove; i++)
            {
                var consumer = _consumers[^1];
                Console.WriteLine($"Stopping consumer {consumer.ConsumerId}...");

                consumer.Cancellation.Cancel();
                _consumers.RemoveAt(_consumers.Count - 1);
            }
        }

        private async IAsyncEnumerable<PipelineItem> ProduceAsync(
            [System.Runtime.CompilerServices.EnumeratorCancellation]
            CancellationToken ct)
        {
            while (!ct.IsCancellationRequested)
            {
                var item = new PipelineItem(++_sequence);
                _metrics.IncrementProduced();

                yield return item;

                await Task.Delay(300, ct);
            }
        }

        private async Task RunAsyncEnumerableConsumerAsync(CancellationToken ct)
        {
            await foreach (var item in ProduceAsync(ct))
            {
                Console.WriteLine($"[AsyncEnum] Consuming {{item}}\"");
                _metrics.IncrementConsumed();

                await Task.Delay(1500, ct);
            }
        }

        private async Task RunSupervisedConsumerAsync(
            int consumerId,
            ChannelReader<PipelineItem> reader,
            CancellationToken ct)
        {
            while (!ct.IsCancellationRequested)
            {
                try
                {
                    await RunConsumerAsync(consumerId, reader, ct);
                }
                catch (OperationCanceledException)
                {
                    break;
                }
                catch (Exception ex)
                {
                    Console.WriteLine($"!! Consumer {consumerId} crashed: {ex.Message}");
                    Console.WriteLine($"!! Restarting consumer {consumerId}...");

                    await Task.Delay(500, ct);
                }
            }
        }

        public void SetMode(PipelineMode mode)
        {
            if (IsRunning)
            {
                Console.WriteLine("Cannot change pipeline mode while running.");
                return;
            }
            _mode = mode;
            Console.WriteLine($"Pipeline mode set to {_mode}.");
        }

        public async Task Drain()
        {
            if (_state != PipelineState.Running)
            {
                Console.WriteLine($"Cannot drain while {_state}.");
                return;
            }
            if (_mode != PipelineMode.Channel)
            {
                Console.WriteLine("Drain mode is only supported in Channel mode.");
                return;
            }

            Console.WriteLine("Entering drain mode...");
            _state = PipelineState.Draining;
            _channel!.Writer.TryComplete();

            await AwaitDrainCompletionAsync();
        }

        public async Task AwaitDrainCompletionAsync()
        {
            if (_state != PipelineState.Draining)
                return;

            Console.WriteLine("Waiting for consumers to drain...");

            await Task.WhenAll(_consumers.Select(c => c.Task));

            Console.WriteLine("Drain completed.");

            _state = PipelineState.Stopped;
        }

        public enum PipelineMode
        {
            Channel,
            AsyncEnumerable
        }
    }
}
