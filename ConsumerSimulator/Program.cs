using ConsumerSimulator.UI;
using System;
using System.Threading.Tasks;

namespace ConsumerSimulator
{
    internal class Program
    {
        static async Task Main(string[] args)
        {
            var controller = new AppController();
            var menu = new Menu(controller);

            await menu.RunAsync();
        }
    }
}