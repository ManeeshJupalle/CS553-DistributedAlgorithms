@echo off
REM ==========================================================================
REM run-experiments.bat -- Reproducible experiment runner for CS 553 project.
REM
REM Windows equivalent of scripts/run-experiments.sh.  Assumes Java 11+ and
REM sbt 1.9.7+ are on PATH.
REM ==========================================================================

setlocal

pushd "%~dp0.."

echo.
echo ============================================================
echo   1/5 Compile + test suite (47 ScalaTest specs)
echo ============================================================
call sbt -batch "clean;compile;test" || goto :error

echo.
echo ============================================================
echo   2/5 Experiment 1 -- Echo + input-node stimuli (8s)
echo ============================================================
call sbt -batch "simCli/runMain edu.uic.cs553.SimMain --config conf/experiment1.conf --run 8" || goto :error

echo.
echo ============================================================
echo   3/5 Experiment 2 -- Peterson-Kearns ring + crashes (20s)
echo ============================================================
call sbt -batch "simCli/runMain edu.uic.cs553.SimMain --config conf/experiment2.conf --run 20" || goto :error

echo.
echo ============================================================
echo   4/5 Experiment 3 -- Zipf + per-node PDF overrides (8s)
echo ============================================================
call sbt -batch "simCli/runMain edu.uic.cs553.SimMain --config conf/experiment3.conf --run 8" || goto :error

echo.
echo ============================================================
echo   5/5 Graph artifact replay -- loads pre-built JSON
echo ============================================================
call sbt -batch "simCli/runMain edu.uic.cs553.SimMain --config conf/sim-default.conf --graph output/graph-echo-extinction-10n.json --run 5" || goto :error

echo.
echo All experiments completed.
popd
exit /b 0

:error
echo.
echo An experiment failed. See output above.
popd
exit /b 1
