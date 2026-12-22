#!/bin/bash
set -e

### Must have the -e flag as it auto aborts on page error. See more details
### below about error handling for it.

# Receive arguments passed from process_rerun_calibration_huc.sh
# (passed explicitly because source commands in the parent script can overwrite exported variables)
calibration_rerun=$1
jobBranchLimit=$2
hucNumber=$3

source ${srcDir}/bash_functions.env

# ***************
# IMPORTANT NOTES:

# This script is called in one of two ways:
#   1)  As part of the fim_process_huc.sh -> run_huc.sh process. 
#       When we call this as part of the run_huc.sh, it is part of either an AWS
#       pipeline or via fim_pipeline.sh and all logs are auto bubble up as part of the
#       bash "tee" commands. But, when we are in rerun mode, there is no "tee" to catch
#       it and bubble it up. We will have to create our own log file and write to it
#       but only when we are in that mode.
#   2)  As part of the recalibration process: rerun-calibration.py -> process_rerun_calibration_huc.sh

# ++++++++++++++++++++++++++++++++++++

# In re-run mode, we are working against the actual outputs_temp directory, but 
# when we are not, we are working against the outputs directory. As a result,
# we will fake out what the value of tempHucDataDir.


#####################################
# CRITICAL NOTE:
#    Due to major time constraints getting the FIM 6.2 release out, this part of the system received minimal testing
#    in relation to the process_rerun_calibration_hucs.sh and rerun_calibration.py chain. It was heavily tested
#    as part of the fim_pipeline chain.
#    and any fixes required will come in near future PR (after FIM 6.2)

# NOTE: Nov 9, 2026
# For reasons yet unknown, despite having the bash declarations above, not all 

echo ""
if [ "$calibration_rerun" = "true" ]; then
    echo "---- Rerunning Calibration for HUC $hucNumber"
else
    echo "---- Start of Calibration for HUC $hucNumber"
fi
echo "---- Started: `date -u`"


# echo "debug stop"
# exit 1

# Check if it is a calibration rerun or not
if [ "$calibration_rerun" = "true" ]; then
    echo -e "${startDiv}[$(ts)] - Reseting hydroTable & scr_full_crosswalked for branches"
    python3 $srcDir/reset_htable_src.py -huc-dir "${tempHucDataDir}"
fi



## RUN AGGREGATE BRANCH ELEV TABLES ##
echo -e "${startDiv}[$(ts)] - Processing usgs & ras2fim elev table aggregation (aggregate_branches_to_huc)"
python3 $srcDir/aggregate_branches_to_huc.py -huc-dir "${tempHucDataDir}" -elev -ras

## RUN THALWEG NOTCHES ADJUSTMENT ROUTINE ##
if [ "$thalweg_notches_adjustment" = "True" ]; then
    echo -e "${startDiv}[$(ts)] - Performing thalweg notches adjustment routine"
    python3 $srcDir/thalweg_notches_adjustment.py -huc-dir $tempHucDataDir
fi

## RUN LONGITUDINAL FILTER ROUTINE ##
if [ "$logitudinal_filter" = "True" ]; then
    echo -e "${startDiv}[$(ts)] - Performing longitudinal discharge adjustment routine"
    python3 $srcDir/longitudinal_flow_adjustment.py -huc-dir $tempHucDataDir
fi

## RUN BATHYMETRY ADJUSTMENT ROUTINE ##
## TODO: Dec 2026: Bathy temp disabled until a seperate PR from Heidi comes in via later PR's
# if [ "$bathymetry_adjust" = "True" ]; then
#     echo -e "${startDiv}[$(ts)] - Performing Bathymetry Adjustment routine"
#     # Run bathymetry adjustment routine
#     aibathy_toggle=${ai_toggle} #:-0}
#     python3 ${srcDir}/bathymetric_adjustment.py \
#         -huc-dir ${tempHucDataDir} \
#         -bathy-ehydro $bathy_file_ehydro \
#         -bathy-aibased $bathy_file_aibased \
#         -ait $aibathy_toggle
# fi

## RUN SYNTHETIC RATING CURVE BANKFULL ESTIMATION ROUTINE ##
if [ "$src_bankfull_toggle" = "True" ]; then
    echo -e "${startDiv}[$(ts)] - Estimating bankfull stage in SRCs"
    # Run SRC bankfull estimation routine routine
    python3 ${srcDir}/identify_src_bankfull.py \
        -huc-dir ${tempHucDataDir} \
        -flows ${bankfull_flows_file} \
        -jb $jobBranchLimit
fi

## RUN SYNTHETIC RATING SUBDIVISION ROUTINE ##
if [ "$src_subdiv_toggle" = "True" ] && [ "$src_bankfull_toggle" = "True" ]; then
    echo -e "${startDiv}[$(ts)] - Performing SRC channel/overbank subdivision routine"
    # Run SRC Subdivision & Variable Roughness routine
    python3 $srcDir/subdiv_chan_obank_src.py \
        -huc-dir $tempHucDataDir \
        -mann $vmann_input_file \
        -jb $jobBranchLimit
fi

## RUN NONMONOTONIC SRC ADJUSTMENT ROUTINE ##
if [ "$nonmonotonic_src_adjustment" = "True" ]; then
    echo -e "${startDiv}[$(ts)] - Performing Nonmonotonic SRC Adjustment routine"
    # Run Nonmonotonic SRCs Adjustment routine -flows $bankfull_flows_file \
    python3 $srcDir/nonmonotonic_src_adjustment.py \
        -huc-dir $tempHucDataDir
fi

# echo "debug stop"
# exit 1


## RUN SYNTHETIC RATING CURVE CALIBRATION W/ USGS GAGE RATING CURVES ##
if [ "$src_adjust_usgs" = "True" ] && [ "$src_subdiv_toggle" = "True" ]; then
    echo -e "${startDiv}[$(ts)] - Performing SRC adjustments using USGS rating curve database"
    # Run SRC Optimization routine using USGS rating curve data (WSE and flow @ NWM recur flow values)
    python3 ${srcDir}/src_adjust_usgs_rating_trace.py \
        -huc-dir ${tempHucDataDir} \
        -usgs-rc $usgs_rating_curve_csv \
        -usgs-sites $usgs_acceptable_gages_path \
        -nwm-recur $nwm_recur_file \
        -jb $jobBranchLimit 
fi

# echo "debug stop"
# exit 1

## RUN SYNTHETIC RATING CURVE CALIBRATION W/ RAS2FIM CROSS SECTION RATING CURVES ##
if [ "$src_adjust_ras2fim" = "True" ] && [ "$src_subdiv_toggle" = "True" ]; then
    echo -e "${startDiv}[$(ts)] - Performing SRC adjustments using ras2fim rating curve database"
    # Run SRC Optimization routine using ras2fim rating curve data (WSE and flow @ NWM recur flow values)
    python3 ${srcDir}/src_adjust_ras2fim_rating.py \
        -huc-dir ${tempHucDataDir} \
        -ras-rc $ras_rating_curve_csv_filename \
        -nwm-recur $nwm_recur_file \
        -jb $jobBranchLimit
fi

# echo "debug stop"
# exit 1


## RUN SYNTHETIC RATING CURVE CALIBRATION W/ BENCHMARK POINTS (.parquet files) ##
if [ "$src_adjust_spatial" = "True" ] && [ "$src_subdiv_toggle" = "True" ]; then
    echo -e "${startDiv}[$(ts)] - Performing SRC adjustments using benchmark point .parquet files"
    python3 $srcDir/src_adjust_spatial_obs.py -huc-dir $tempHucDataDir -jb $jobBranchLimit 
fi

## PERFORM MANUAL CALIBRATION
if [ "$manual_calb_toggle" = "True" ] && [ -f $man_calb_file ]; then
    echo -e "${startDiv}[$(ts)] - Performing manual calibration"
    python3 $srcDir/src_manual_calibration.py \
        -huc-dir $tempHucDataDir \
        -calb-file $man_calb_file
fi

## AGGREGATE BRANCH TABLES ##
echo -e "${startDiv}[$(ts)] - Aggregating branch hydrotables"
python3 $srcDir/aggregate_branches_to_huc.py \
    -huc-dir $tempHucDataDir \
    -htable \
    -bridge \
    -road \
    -building

echo "---- End of Calibration for HUC $hucNumber"
echo "---- Ended: `date -u`"
echo
