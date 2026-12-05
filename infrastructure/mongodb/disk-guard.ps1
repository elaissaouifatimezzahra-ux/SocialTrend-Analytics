function Test-MongoDBDiskBudget {
    param(
        [Parameter(Mandatory=$true)][long]$BaselineFreeBytes,
        [Parameter(Mandatory=$true)][long]$CurrentFreeBytes
    )
    # MongoDB-only exception authorized by the user; all other component budgets stay unchanged.
    $budgetBytes = 3GB
    $safetyBytes = [long][Math]::Floor(2.9GB)
    $reserveBytes = 12GB
    $growthBytes = $BaselineFreeBytes - $CurrentFreeBytes
    [pscustomobject]@{
        GlobalGrowthBytes = $growthBytes
        BudgetBytes = $budgetBytes
        SafetyLimitBytes = $safetyBytes
        MinimumReserveBytes = $reserveBytes
        BudgetSatisfied = ($growthBytes -le $budgetBytes)
        SafetySatisfied = ($growthBytes -le $safetyBytes)
        ReserveSatisfied = ($CurrentFreeBytes -ge $reserveBytes)
        Allowed = ($growthBytes -le $safetyBytes -and $CurrentFreeBytes -ge $reserveBytes)
    }
}
