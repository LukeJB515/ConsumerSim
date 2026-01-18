using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;
using static ConsumerSimulator.AppController;

namespace ConsumerSimulator.UI
{
    public class Menu
    {
        private readonly AppController _controller;

        public Menu(AppController controller)
        {
            _controller = controller;
        }

        public async Task RunAsync()
        {
            bool exitRequested = false;

            while (!exitRequested)
            {
                Console.WriteLine($"State: {_controller.State}"); //new code associated with the intro of the _state logic
                PrintMenu();
                Console.Write("> ");

                var choice = Console.ReadLine();

                //string? input = Console.ReadLine(); //in case the above var choice doesn't work out later

                switch (choice)
                {
                    case "1":
                        _controller.Start();
                        break;

                    case "2":
                        await _controller.StopAsync();
                        break;

                    case "3":
                        Console.Write("Enter number of consumers: ");
                        if (int.TryParse(Console.ReadLine(), out int newCount))
                        {
                            _controller.SetConsumerCount(newCount);
                        }
                        else
                        {
                            Console.WriteLine("Invalid number.");
                        }
                        break;

                    case "4":
                        var m = _controller.Metrics;
                        Console.WriteLine(
                            $"Produced: {m.Produced}, " +
                            $"Consumed: {m.Consumed}, " +
                            $"InFlight: {m.InFlight}");
                        break;

                    case "5":
                        Console.WriteLine("Select mode:");
                        Console.WriteLine("1. Channel");
                        Console.WriteLine("2. AsyncEnumerable");

                        var modeInput = Console.ReadLine();
                        if (modeInput == "1")
                            _controller.SetMode(PipelineMode.Channel);
                        else if (modeInput == "2")
                            _controller.SetMode(PipelineMode.AsyncEnumerable);
                        else
                            Console.WriteLine("Invalid selection.");
                        break;

                    case "6":
                        await _controller.Drain();
                        break;

                    case "0":
                        exitRequested = true;
                        await _controller.StopAsync();
                        break;

                    default:
                        Console.WriteLine("Invalid selection");
                        break;
                }
            }
        }

        private void PrintMenu()
        {
            Console.WriteLine();
            Console.WriteLine("=== Async Console Playground ===");
            Console.WriteLine("1. Start background task");
            Console.WriteLine("2. Stop background task");
            Console.WriteLine("3. Set consumer count");
            Console.WriteLine("4. View metrics");
            Console.WriteLine("5. Set pipeline mode");
            Console.WriteLine("6. Drain pipeline");
            Console.WriteLine("0. Exit");
        }
    }
}
