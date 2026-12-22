#!/bin/bash
set -eE         # Critical: We need the -e in place which means file in place if an error occurs.
#                 HOWEVER.. as soon as we turn on the error TRAP, we need to have it turned back off again
#                 otherwise the trap will not fire. Just above the TRAP, I add set +e to let trapping handling it.
set -o pipefail  # Crucial: Forces the pipe to fail if the subscript fails but only when a pipe is used.

# There are some places in this script we do not not want trapping turn on, such as making folders
# validating and setting variables, but as soon as we do that, we turn on error handling, so we
# can handle most logic and ensure it gets trapped, then always copied from the temp dir.
# It is not a perfect solution, but still a very good one and better than we had.

### Yes.. not all of our .sh files are the same with the -e flag, by design.

:
usage ()
{
    echo "
    Why is this file here and it appears to be using duplicate export variables?
    For portability, we can make a direct call to this file with two parameters: HUC Number & Run Name;
    which correspond to the -n argument in fim_pipeline.sh and fim_pre_processing.sh.

    This file will catch any and all errors from src/run_huc.sh, even if that script aborts.

    It is not possible to call src/run_huc.sh directly, as it relies on exported values from this file.
        src/run_huc.sh will futher process branches (src/process_branch.sh) in parallel.

    Usage: ./fim_process_huc.sh <name_of_your_run> <huc8>

    Produce FIM hydrofabric datasets for a single unit and branch scale.
    - Note: fim_pre_processing.sh must have been already run. This script does
        not include post processing (see fim_pipeline.sh).
        Only a single HUC and its branches will be processed.

    Arguments:
        1) run name
        2) HUC number
            Example:

                /foss_fim/fim_process_huc.sh hand_test 05030104
    "
}

# print usage if agrument is '-h' or '--help'
if [ "$1" = "-h" ] || [ "$1" = "--help" ]; then
    usage
    exit 22
fi

export runName=$1
export hucNumber=$2

# print usage if arguments empty
if [ "$runName" = "" ]
then
    echo "ERROR: Missing run time name argument (1st argument)"
    usage
    exit 22
fi

if [ "${hucNumber}" = "" ]
then
    echo "ERROR: Missing hucNumber argument (2nd argument)"
    usage
    exit 22
fi

re='^[0-9]+$'
if ! [[ $hucNumber =~ $re ]] ; then
   echo "Error: hucNumber is not a number" >&2 
   usage
   exit 22
fi

## huc data

export tempRunDir=$workDir/$runName
export outputDestDir=$outputsDir/$runName
export tempHucDataDir=$tempRunDir/${hucNumber}
export outputHucDataDir=${outputDestDir}/${hucNumber}
export tempBranchDataDir=${tempHucDataDir}/branches
export current_branch_id=0

if [ -d "$outputHucDataDir" ]; then
    rm -rf $outputHucDataDir
fi

# In case of aborted attempts earlier
if [ -d "$tempHucDataDir" ]; then
    rm -rdf $tempHucDataDir
fi

source $srcDir/bash_functions.env
source $srcDir/bash_variables.env

export hucLogFile="$tempHucDataDir/logs/huc_${hucNumber}_unit.log"
export warningLogFile="$tempHucDataDir/logs/huc_${hucNumber}_warnings.log"
export log_scan_tool_failed_file="$tempHucDataDir/logs/log_scan_tool_failed_${hucNumber}.log"
export errorLogFile="$tempHucDataDir/logs/huc_${hucNumber}_error_report.csv"

# No matter what happens, this will execute and copy the folder from temp to outputs
# starting from the trap 'exit_and_copy' EXIT and down, ie) the arg tests above
exit_and_copy() {

    set +e  # shut off auto exit on error
    wait
    compile_error_report
    echo ""
    # Yes.. we let this log to the hucLogFile so error seach tools can look only in this huc file.
    date -u
    l_echo "---- HUC processing for $hucNumber is complete" "${hucLogFile}"
    Calc_Duration "Duration for huc processing : " $huc_start_time "${hucLogFile}"
    echo

    # Ensure all child folders and files are set to the perms we want
    chmod -R 777 $tempHucDataDir
    
    echo "============================================================================================="
    echo ""
    echo "***** Starting copying folder temp directory: $tempHucDataDir to output directory: ${outputHucDataDir}"
    msg_complete="HUC processing complete (UTC): $(date -u '+%Y-%m-%d %H:%M:%S')"
    l_echo $msg_complete "${hucLogFile}"
    # cp -r --no-preserve=ownership "${tempHucDataDir}/" "${outputHucDataDir}/"
    # sync
    # cp -r "${tempHucDataDir}/" "${outputHucDataDir}/"
    rsync -ar --no-perms --no-owner --no-group  "${tempHucDataDir}/" "${outputHucDataDir}/"
    rm -rdf $tempHucDataDir
    # sleep 5
    wait

    echo "***** Copy complete, removed old temp directory"
    echo "============================================================================================="    
    echo ""
    exit 0  # for fim_process_huc, we always want to return a 0 so the rest of the HUCs continue
}

compile_error_report() {

    l_echo $startDiv"Compiling err..or report" $hucLogFile

    # Note: This is a special log file system.
    # If it runs succesfully, it will add message to the standard huc log file.
    # But if this script itself fails, it gets a special log file.
    # python3 $srcDir/utils/huc_process_error_report.py \
    # -u $hucNumber -s $hucLogFile -o $errorLogFile >> $hucLogFile 2> $log_scan_tool_failed_file
    touch $log_scan_tool_failed_file  # make an empty file
    python3 $srcDir/utils/huc_process_error_report.py \
    -u $hucNumber -s $hucLogFile -o $errorLogFile >> $hucLogFile 2>> $log_scan_tool_failed_file
    # echo "after huc_process_error_report"
    sleep 2

    # Delete the file if it is empty. The line above will create an empty file if there is no error
    # echo "scan value (1) is ${log_scan_tool_failed_file}"
    # and in this case, I do not want an empty file
    if [ ! -s $log_scan_tool_failed_file ]; then
        # echo "scan (2) value is ${log_scan_tool_failed_file}"
        rm $log_scan_tool_failed_file
    else
        l_echo "Continuing processing of other hucs when applicable, stand by" $hucLogFile
    fi
    sleep 2
    echo ""
}


# TODO: July 2026: using setfacl is a power tool to help manage perms settings
# but it is not yet in our Docker build. See notes in Dockerfile.dev
# Set default permissions for the owner, group, and others
# This forces 775 (rwxrwxr-x) on all newly created files and folders
# setfacl -d -m u::rwx $tempHucDataDir
# setfacl -d -m g::rwx $tempHucDataDir
# setfacl -d -m o::rx $tempHucDataDir
# In the meantime, we have a weird combination of inefficient chmod everywhere.

# This safety net catches the exit command and runs your final lines
# but only from this point down. This helps ensure outputs data is copied from temp to outputs
# from here down. Not perfect, but pretty good.
trap 'exit_and_copy' EXIT
# Error handling starts from here down.

# Note: While the error log file will capture errors from this page or its "tee" returns,
# it does not include some errors and exceptions recorded inside the child .sh files. 
# We will catch those via error search tools.

# set +e  # turns off, yes off, the system no longer auto aborts, as trapping will handle it from from here down.
trap 'handle_error $LINENO $hucLogFile' ERR

mkdir -p $tempHucDataDir
mkdir -p $tempBranchDataDir
mkdir -p $tempHucDataDir/logs
mkdir -p $tempHucDataDir/logs/branch
chmod 777 $tempHucDataDir
chmod 777 $tempBranchDataDir
chmod 777 $tempHucDataDir/logs

## INITIALIZE TOTAL TIME TIMER ##
export huc_start_time="$(date +%s)"

echo
echo "=========================================================================="
l_echo "---- Start of huc processing for $hucNumber" "${hucLogFile}"
l_echo "---- Started: `date -u`" "${hucLogFile}"

# Random 0.1 to 6.1 second sleep timer to help with contention of all hucs hitting the same code at the same time.
# ie: heavy Taudem or GDAL calls.
sleep 0.$((100 + RANDOM % 6000))

# Process the actual huc
# 'tee' catches all screen outputs from all pages and scripts all the way back, including
# all branch responses. Errors and output, even if an error occurs.

trap - ERR  # trap ERR OFF as it will mess with the return Pipestatus
/usr/bin/time -v $srcDir/run_huc.sh 2>&1 | tee -a $hucLogFile
# TODO (very low priority): fix this to the formatted version for the time command
# /usr/bin/time -f "$time_cmd_format" $srcDir/run_huc.sh 2>&1 | tee $hucLogFile

# 'tee' catches all screen outputs from all pages and scripts including any
#    child scripts (delin, process_branch, etc).

# We are using PIPESTATUS as the almost always is more than one exit code.
# At a min, one from the "run_huc.sh" and other on the other side of the pipe by the "tee"
# command. ie) The run_huc.sh might return a 127, but the "tee" command was successfull
# copy it to a file, so returns a 0.
# and yes.. we can not use the $? as we are messing with exit codes

# we do this way instead of working directly with stderr and stdout
# as they were messing with output logs which we always want.
# Note: branches will always return a zero as they are trapped, but they are logged correctly.

return_codes=( "${PIPESTATUS[@]}" )  # Note: HAS to be the very next line after the time and tee line above
for code in "${return_codes[@]}"; do
    # go with the exit code for now
    if [ "$code" -eq 0 ]; then
        echo > /dev/null # do nothing clean
        # do nothing
    elif [ "$code" -eq 60 ]; then
        l_echo "----------------------------------------" "$hucLogFile"
        l_echo "***** Acceptable Exit status: $code - HUC has no valid branches [[HUC: $hucNumber]]" "$hucLogFile"
        l_echo "----------------------------------------" $hucLogFile
    elif [ "$code" -eq 61 ]; then
        l_echo "----------------------------------------" "$hucLogFile"
        l_echo "***** Acceptable Exit status: $code - HUC has no remaining valid flowlines [[HUC: $hucNumber]]" "$hucLogFile"
        l_echo "----------------------------------------" "$hucLogFile"
    else
        l_echo "----------------------------------------" "$hucLogFile"
        l_echo "***** Error Exit status: $code detected *****"  "$hucLogFile"
        l_echo "----------------------------------------" "$hucLogFile"
    fi
done

# Turn ERR it back on for the rest of the page
# trap 'handle_error $LINENO $hucLogFile' ERR
grep -i -n "warning" "$hucLogFile" > "$warningLogFile" || true

# exit_and_copy will be copied here if not earlier,
# depending on exceptions or errors from the TRAP ... ERR and down.
# in 'exit_and_copy', will also do the error log scanning
# sleep 10
# echo "leaving fim_process_huc.sh"
# sleep 10
