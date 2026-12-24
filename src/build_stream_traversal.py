import argparse
import sys

import geopandas as gpd


gpd.options.io_engine = "pyogrio"


'''
Description:
        This tool creates unique IDs for each segment and builds the To_Node, From_Node, and NextDownID
        columns to traverse the network.
Required Arguments:
        streams   = stream network
        wbd8          = HUC8 boundary dataset
        hydro_id       = name of ID column (string)
'''


def trace():
    import inspect
    import traceback

    tb = sys.exc_info()[2]
    tbinfo = traceback.format_tb(tb)[0]
    line = tbinfo.split(", ")[1]
    filename = inspect.getfile(inspect.currentframe())
    # Get Python syntax error
    synerror = traceback.format_exc().splitlines()[-1]
    return line, filename, synerror


from_node = "From_Node"
to_node = "To_Node"
next_down_id = "NextDownID"


class build_stream_traversal_columns(object):
    '''Tool class for updating the next down IDs of stream features.'''

    def __init__(self):
        '''Define tool properties (tool name is the class name).'''
        self.label = 'Find Next Downstream Line'
        self.description = (
            '''Finds next downstream line, retrieves its HydroID and stores it in the NextDownID field.'''
        )

    def execute(self, streams, wbd8, hydro_id):
        try:
            sOK = 'OK'

            # check for HydroID; Assign if it doesn't exist
            if hydro_id not in streams.columns:
                print("Required field " + hydro_id + " does not exist in input. Generating..")

                # Get stream midpoint
                stream_midpoint = [line.interpolate(0.5, normalized=True) for line in streams.geometry]

                stream_md_gpd = gpd.GeoDataFrame(
                    {'geometry': stream_midpoint}, crs=streams.crs, geometry='geometry'
                )
                stream_wbdjoin = gpd.sjoin(stream_md_gpd, wbd8, how='left', predicate='within')
                stream_wbdjoin = stream_wbdjoin.rename(columns={"geometry": "midpoint", "fimid": "HUC8id"})
                streams = streams.join(stream_wbdjoin).drop(columns=['midpoint'])

                streams['seqID'] = (
                    (streams.groupby('HUC8id', dropna=False).cumcount(ascending=True) + 1)
                    .astype('str')
                    .str.zfill(4)
                )
                streams = streams.loc[streams['HUC8id'].notna(), :]
                if streams.HUC8id.dtype != 'str':
                    streams.HUC8id = streams.HUC8id.astype(str)
                if streams.seqID.dtype != 'str':
                    streams.seqID = streams.seqID.astype(str)

                streams = streams.assign(hydro_id=lambda x: x.HUC8id + x.seqID)
                streams = streams.rename(columns={"hydro_id": hydro_id}).sort_values(hydro_id)
                streams = streams.drop(columns=['HUC8id', 'seqID'])
                streams[hydro_id] = streams[hydro_id].astype(int)
                print('Generated ' + hydro_id)

            # Check for TO/From Nodes; Assign if doesnt exist
            bOK = True
            if from_node not in streams.columns:
                print("Field " + from_node + " does not exist in input ")
                bOK = False
            if to_node not in streams.columns:
                print("Field " + to_node + " does not exist in input. Generating..")
                bOK = False

            if bOK is False:
                streams = streams.sort_values(by=[hydro_id], ascending=True).copy()

                # Number the nodes in the order that the streams reach them
                nodes = {}
                from_nodes, to_nodes = [], []
                bhasnullshape = False
                for lineString in streams.geometry:
                    if lineString:
                        x, y = lineString.coords.xy
                        first_point = (round(x[0], 7), round(y[0], 7))
                        last_point = (round(x[-1], 7), round(y[-1], 7))
                        from_nodes.append(nodes.setdefault(first_point, len(nodes) + 1))
                        to_nodes.append(nodes.setdefault(last_point, len(nodes) + 1))
                    else:
                        from_nodes.append('')
                        to_nodes.append('')
                        bhasnullshape = True

                streams[from_node] = from_nodes
                streams[to_node] = to_nodes

                if bhasnullshape is True:
                    print("Some of the input features have a null shape.")
                    print(from_node + " and " + to_node + " fields cannot be populated for those features.")
                else:
                    print('Generated To/From Nodes')

            # Create NextDownID field: the first stream that starts where this one ends, or -1 if there is none
            first_stream = {}
            for node, stream_id in zip(streams[from_node], streams[hydro_id]):
                first_stream.setdefault(node, stream_id)

            streams[next_down_id] = [first_stream.get(node, -1) for node in streams[to_node]]

            tReturns = (sOK, streams)

        except Exception:
            sOK = "{}".format(trace())
            tReturns = (sOK,)
        return tReturns


if __name__ == '__main__':
    try:
        ap = argparse.ArgumentParser()
        ap.add_argument("-p", "--parameters", nargs='+', default=[], required=True, help="list of parameters")
        args = ap.parse_args()
        streams = args.parameters[0]
        wbd8 = args.parameters[1]
        hydro_id = args.parameters[2]

        oProcessor = build_stream_traversal_columns()
        params = (streams, wbd8, hydro_id)
        tResults = None
        tResults = oProcessor.execute(params)

        del oProcessor
    except Exception as e:
        print(repr(e))
