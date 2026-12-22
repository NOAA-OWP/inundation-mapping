#!/bin/bash 

### All output and errors going to screen and will be caught and rolled up via the "tee"
### command in fim_process_huc.sh (through run_huc.sh -> fim_process_huc.sh)
### Yes.. not all of our .sh files are the same with the -e flag, be design.


# It is strongly recommended that you do not call src/run_by_branch.sh directly.
# Call this file instead, and let it call run_by_branch.sh as it will trap all 
# and any exceptions from run_by_branch.sh.
# This is a key part to handling .sh exceptions.

# This script does not need its own trap if there are errors on this page
# because, as mentioned, it auto goes to screen, then log rollups and usign l_echo has no value.

###############################
## Return status Codes:
#   As per bash standards, an exit code of 0 is success
#   but we will override the usage of an exit code from this script, to the bash parallel in run_huc.sh
#   Some of the exceptions and errors we catch such as 61,  64 and 65 are "acceptable" errors. We just
#   Log them with special codes and continue with processing the rest of the branches and the huc continues
#   processing.  For an "acceptable" code, we will override its exit code from process_branch to be a code
#   of 0 (success).

#   However... if this script returns anything else, we will let it return an exit code of 1 which tells
#   run_huc.sh to stop further process and skip to cleanup.

###############################

runName=$1
hucNumber=$2
branchId=$3

source $srcDir/bash_functions.env

# Sets the exit code with a default value, meaning "unset"
# If the script completes successfully, this will become the value of 0.
# Otherwise, the code should be the value of 1 which tells run_huc to stop processing
# after all branches are done
BRANCH_EXIT_CODE=99

cleanup() {
    # # 1. Clear out any remaining background jobs safely
    # trap - EXIT
    # (setsid kill 0 2>/dev/null) &
    # bg_pid=$!
    
    # wait "$bg_pid"
    # bg_exit_code=$?
    # echo "Background job exited with: $exit_code"

    if (( BRANCH_EXIT_CODE == 99 )); then
        # see if it picked up an error code while shutting down the child process under process_branch
        if (( bg_pid != 0 )); then
            BRANCH_EXIT_CODE=bg_exit_code 
        else
            BRANCH_EXIT_CODE=0  # success
        fi
    fi

    exit $BRANCH_EXIT_CODE

}
# Attach the cleanup function to both standard EXIT and termination signals
trap cleanup EXIT SIGTERM SIGINT

#########################
# We really do not use the branch log file as it is all auto rolled up in the huc level log.
# We leave it there to make it easier to quicky jump to get details, even though it is fully
# duplicated in the huc level log.
branch_log_file_name=$tempHucDataDir/logs/branch/"$hucNumber"_branch_"$branchId".log

# Note: By design, there no scanning tools using the branch logs.
# And we do not want any error scaning, just echos so it can be picked up by fim_process_hucs.sh "tee" command
#########################

## INITIALIZE TOTAL TIME TIMER ##
branch_start_time=`date +%s`

echo
echo "++++++++++++++++++++++++++++++++++++"
l_echo $startDiv"Processing HUC: $hucNumber - branch_id: $branchId [$(date "+%I:%M%p")]" "${branch_log_file_name}"

# l_echo "---- Started: " "${branch_log_file_name}"

# Put in a random time 0 to 10 second sleep to help space out branches a little
sleep $((RANDOM % 11))

/usr/bin/time -v $srcDir/run_by_branch.sh $hucNumber $branchId 2>&1 | tee -a $branch_log_file_name
# /usr/bin/time -f "$time_cmd_format" $srcDir/run_by_branch.sh $hucNumber $branchId 2>&1 | tee $branch_log_file_name

# See note in fim_process_huc.sh talking about PIPESTATUS info
return_codes=( "${PIPESTATUS[@]}" )
l_echo "..........................." "${branch_log_file_name}"

# By simply using echo, it goes to screen which is then rolled up to run_huc.sh
# and fim_process_huc.sh which catches it via its "tee" command
# Most of these can end up in the huc log twice and that is ok.
for code in "${return_codes[@]}"
do
    # Note: It was tricky to load in the fim_enum into bash, so we will just
    # go with the exit code for now
    if [ $code -eq 0 ]; then
        echo > /dev/null # do nothing clean
        # do nothing
    elif [ $code -eq 61 ]; then
        l_echo $branch_log_file_name
        l_echo "Acceptable Exit Status: $code -- Branch has no valid flowlines. [[BranchID: $branchId]]" "${branch_log_file_name}"
        # rm -rf $tempHucDataDir/branches/$branchId/  # keep for debugging
    elif [ $code -eq 64 ]; then
        l_echo $branch_log_file_name
        l_echo "Acceptable Exit Status: $code -- Branch has no crosswalks.  [[BranchID: $branchId]]" "${branch_log_file_name}"
        # rm -rf $tempHucDataDir/branches/$branchId/  # keep for debugging
    elif [ $code -eq 65 ]; then
        l_echo $branch_log_file_name
        l_echo "Acceptable Exit Status: $code -- Too many HydroIDs or a HydroID with more" \
        " than 8 digits in gw catchments to convert to Int16   [[BranchID: $branchId]]" "${branch_log_file_name}"
        # rm -rf $tempHucDataDir/branches/$branchId/   # keep for debugging
    elif [ $code -ne 0 ]; then
        l_echo $branch_log_file_name
        l_echo "***** ERROR - Exit status: $code detected for [[BranchID: $branchId]] *****" "${branch_log_file_name}"
        BRANCH_EXIT_CODE=1
    fi
done

l_echo $startDiv"End Branch Processing for Branch $branchId ..." "${branch_log_file_name}"
date -u
Calc_Duration "Branch processing duration : " $branch_start_time "${branch_log_file_name}"
l_echo "++++++++++++++++++++++++++++++++++++" "${branch_log_file_name}"
l_echo "" "${branch_log_file_name}"
