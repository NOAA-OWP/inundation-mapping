#!/bin/bash -e
### Yes.. not all of our .sh files are the same with the -e flag, be design.

:
usage()
{
    echo "
    Processing of HUC's comes in three sections. You can run 'fim_pipeline.sh' which will run
        the three main scripts: 'fim_pre_processing.sh', 'fim_process_huc.sh' & 'fim_post_processing.sh'.

    Usage : fim_pipeline.sh -u <huc8> -n <name_of_your_run>

    All arguments to this script are passed to 'fim_pre_processing.sh'.
    REQUIRED:
      -u/--hucList      : HUC8s to run; more than one HUC8 should be passed in quotes (space delimited).
                            A line delimited file, with a .lst extension, is also acceptable.
                            HUC8s must be present in inputs directory.
      -n/--runName      : A name to tag the output directories and log files (only alphanumeric).

    OPTIONS:
      -h/--help         : Print usage statement.
      -c/--config       : Configuration file with bash environment variables to export
                        - Default: config/params_template.env
      -ud/--unitDenylist
                        A file with a line delimited list of files in UNIT (HUC) directories to be
                            removed upon completion.
                        - Default: config/deny_unit.lst
                        - Note: if you want to keep all output files (aka.. no files removed),
                            use the word NONE as this value for this parameter.
      -bd/--branchDenylist
                        A file with a line delimited list of files in BRANCHES directories to be
                            removed upon completion of branch processing.
                        - Default: config/deny_branches.lst
                        - Note: if you want to keep all output files (aka.. no files removed),
                            use the word NONE as this value for this parameter.
      -zd/--branchZeroDenylist
                        A file with a line delimited list of files in BRANCH ZERO directories to
                            be removed upon completion of branch zero processing.
                        - Default: config/deny_branch_zero.lst
                        - Note: If you want to keep all output files (aka.. no files removed),
                            use the word NONE as this value for this parameter.
      -jh/--jobLimit    : Max number of concurrent HUC jobs to run. Default 1 job at time.
      -jb/--jobBranchLimit
                        Max number of concurrent Branch jobs to run. Default 1 job at time.
                        - Note: Make sure that the product of jh and jb plus 2 (jh x jb + 2)
                            does not exceed the total number of cores available.
      -o                : Overwrite outputs if they already exist.
      -x                : If this param is included, the crosswalk will be evaluated.
      
    Running 'fim_pipeline.sh' is a quicker process than running all three scripts independently; however,
        you can run them independently if you like. The three sections are:

            - 'fim_pre_processing.sh' : This section must be run first as it creates the basic output folder
                for the run. Key files and folders for the next two sections are also created.

            - 'fim_process_huc.sh' : This script processes one and exactly one HUC8 plus all of its
                related branches. While it can only process one, you can run this script multiple times,
                each with different HUC (or overwriting a HUC). When you run 'fim_pipeline.sh',
                when more than one HUC is provided, this script is iterated over, and parallelized.
                For each HUC provided, 'fim_pipeline.sh' will call 'fim_process_huc.sh'.
                Using the 'fim_process_huc.sh' script allows for a run / rerun of a HUC, or running other
                HUCs at different times / days or even in different docker containers. It will honor
                values in the 'runtime_args.env' that was created in pre_processing.

            - 'fim_post_processing.sh' : This section takes all of the HUCs that have been processed,
                aggregates key information from each HUC directory and looks for errors across all HUC
                folders. 
    "
    exit
}

# print usage if agrument is '-h' or '--help'
if [ "$1" = "-h" ] || [ "$1" = "--help" ]; then
    usage
fi

## LOAD AND VALIDATE INCOMING ARGUMENTS
source ${srcDir}/bash_functions.env
pipeline_start_time=$(date +"%Y-%m-%d_%H-%M-%S")
pipeline_duration_start_time=`date +%s`

echo
echo "======================= Start of fim_pipeline.sh ========================="

# Parse out the incoming arguments to pre-processing
. $projectDir/fim_pre_processing.sh "$@"

### runName and outputDestDir are created via export in fim_pre_processing.sh
pipe_log_file_name=$outputDestDir/logs/fim_pipeline.log
process_wb_file=$projectDir/fim_process_huc.sh

l_echo "---- Started: ${pipeline_start_time}" $pipe_log_file_name
echo 

# PROCESS THE UNITS (And branches)
# Why an if and else? .. watch the number of colons.
l_echo  "---- Unit (HUC) processing is started" $pipe_log_file_name

# By having " || true " on the end of the command, if one branch fails, the rest will continue
if [ -f "$hucList" ]; then
    if [ "$jobHucLimit" = "1" ]; then
        parallel --verbose --lb -j $jobHucLimit --colsep ',' --joblog $logFile -- $process_wb_file $runName :::: $hucList || true
    else
        parallel -j $jobHucLimit --colsep ',' --joblog $logFile -- $process_wb_file $runName :::: $hucList
    fi
else
    if [ "$jobHucLimit" = "1" ]; then
        parallel --verbose --lb -j $jobHucLimit --colsep ',' --joblog $logFile -- $process_wb_file $runName ::: $hucList
    else
        parallel -j $jobHucLimit --colsep ',' --joblog $logFile -- $process_wb_file  $runName  ::: $hucList
    fi
fi

wait
sync
l_echo "---- Unit (HUC) processing is complete" $pipe_log_file_name
l_echo "----  `date -u`" $pipe_log_file_name
Calc_Duration "HUC Duration : " $pipeline_duration_start_time $pipe_log_file_name
l_echo  "---------------------------------------------------" $pipe_log_file_name

## POST PROCESSING
# Pipe into post processing
${projectDir}/fim_post_processing.sh -n $runName

echo

# echo "======================== End of fim_pipeline for $runName =========="
# date -u
# Calc_Duration "Total Duration is ... " $pipeline_start_time "
# echo

l_echo "======================== End of fim_pipeline for $runName ==========" $pipe_log_file_name
l_echo "---- Ended: `date -u`" $pipe_log_file_name
Calc_Duration "Fim Pipeline Duration is ... " $pipeline_duration_start_time $pipe_log_file_name
echo
# Exit the script
exit 0
