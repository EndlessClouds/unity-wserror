public struct UnmanagedRateManager
{
    private double _lastTickTime;
    private readonly double _interval;

    /// <summary>
    /// Initializes the manager with a target frequency (e.g., 30).
    /// </summary>
    public UnmanagedRateManager(float rateHz)
    {
        _interval = 1.0 / rateHz;
        _lastTickTime = 0;
    }

    /// <summary>
    /// Checks if enough time has passed to trigger the next "tick".
    /// </summary>
    /// <param name="currentTime">Pass in Time.ElapsedTime for high precision.</param>
    public bool ShouldTick(double currentTime)
    {
        if (currentTime - _lastTickTime >= _interval)
        {
            // Update the last tick time. 
            // Using an increment ensures we don't "drift" over time.
            _lastTickTime = currentTime;
            return true;
        }

        return false;
    }
}