import click
from dms_datastore.download_noaa import download_noaa_cli
from dms_datastore.download_hycom import download_hycom_cli
from dms_datastore.download_hrrr import download_hrrr_cli
from dms_datastore.download_etss import download_etss_cli
from dms_datastore.download_gfs import download_gfs_cli
from dms_datastore.download_rrfs import download_rrfs_cli
from dms_datastore.download_rtma import download_rtma_cli
from dms_datastore.download_wcofs import download_wcofs_cli
from dms_datastore.download_rtofs import download_rtofs_cli
from dms_datastore.download_stofs2d import download_stofs2d_cli
from dms_datastore.download_cdec import download_cdec_cli
from dms_datastore.download_nwis import download_nwis_cli
from dms_datastore.download_des import download_des_cli
from dms_datastore.download_ncro import download_ncro_cli
from dms_datastore.download_mokelumne import download_mokelumne_cli
from dms_datastore.download_ucdipm import download_ucdipm_cli
from dms_datastore.download_cimis import download_cimis_cli
from dms_datastore.download_dcc import download_dcc_cli
from dms_datastore.download_montezuma_gates import download_montezuma_gates_cli
from dms_datastore.download_smscg import download_smscg_cli
from dms_datastore.compare_directories import compare_dir_cli
from dms_datastore.read_block import read_block_cli
from dms_datastore.populate_repo import populate_main_cli
from dms_datastore.station_info import station_info_cli
from dms_datastore.reformat import reformat_cli
from dms_datastore.auto_screen import auto_screen_cli
from dms_datastore.inventory import inventory_cli
from dms_datastore.usgs_multi import usgs_multi_cli
from dms_datastore.delete_from_filelist import delete_from_filelist_cli
from dms_datastore.caching import data_cache_cli
from dms_datastore.merge_files import merge_files_cli
from dms_datastore.dropbox_data import dropbox_cli
from dms_datastore.coarsen_file import coarsen_ts_cli
from dms_datastore.update_repo import main as update_repo_cli
from dms_datastore.update_flagged_data import main as update_flagged_data_cli
from dms_datastore.rationalize_time_partitions import rationalize_time_partitions_cli
from dms_datastore.des_view_overlap import des_view_overlap_cli
from dms_datastore.spot_check import spot_check_cli
from dms_datastore.populate_daily import populate_daily_cli
from dms_datastore.populate_core_series import populate_core_series_cli
from dms_datastore.processed.process_elev_data import process_elev_cli
from dms_datastore.processed.process_ccfb_gate_height import process_ccfb_gate_height_cli
from dms_datastore.processed.process_ccfb_waterlevel import process_ccfb_waterlevel_cli
from dms_datastore.processed.process_yolo import process_yolo_cli
from dms_datastore.processed.process_vns_sjl import process_vns_sjl_cli
from dms_datastore.processed.process_flow import process_flow_cli

@click.group(help="DMS CLI tools for data processing and extraction.")
@click.help_option("-h", "--help")  # Add the help option at the group level
def cli():
    """Main entry point for dms_datastore commands."""
    pass


# Register the commands
cli.add_command(download_noaa_cli, "download_noaa")
cli.add_command(download_hycom_cli, "download_hycom")
cli.add_command(download_hrrr_cli, "download_hrrr")
cli.add_command(download_etss_cli, "download_etss")
cli.add_command(download_gfs_cli, "download_gfs")
cli.add_command(download_rrfs_cli, "download_rrfs")
cli.add_command(download_rtma_cli, "download_rtma")
cli.add_command(download_wcofs_cli, "download_wcofs")
cli.add_command(download_rtofs_cli, "download_rtofs")
cli.add_command(download_stofs2d_cli, "download_stofs2d")
cli.add_command(download_cdec_cli, "download_cdec")
cli.add_command(download_nwis_cli, "download_nwis")
cli.add_command(download_des_cli, "download_des")
cli.add_command(download_ncro_cli, "download_ncro")
cli.add_command(download_mokelumne_cli, "download_mokelumne")
cli.add_command(download_ucdipm_cli, "download_ucdipm")
cli.add_command(download_cimis_cli, "download_cimis")
cli.add_command(download_dcc_cli, "download_dcc")
cli.add_command(download_montezuma_gates_cli, "download_montezuma_gates")
cli.add_command(download_smscg_cli, "download_smscg")
cli.add_command(dropbox_cli, "dropbox")
cli.add_command(compare_dir_cli, "compare_directories")
cli.add_command(read_block_cli, "data_block")
cli.add_command(populate_main_cli, "populate_repo")
cli.add_command(station_info_cli, "station_info")
cli.add_command(reformat_cli, "reformat")
cli.add_command(auto_screen_cli, "auto_screen")
cli.add_command(inventory_cli, "inventory")
cli.add_command(usgs_multi_cli, "usgs_multi")
cli.add_command(delete_from_filelist_cli, "delete_from_filelist")
cli.add_command(data_cache_cli, "data_cache")
cli.add_command(merge_files_cli, "merge_files")
cli.add_command(coarsen_ts_cli, "coarsen")
cli.add_command(update_flagged_data_cli,"updated_flagged_data")
cli.add_command(update_repo_cli,"update_repo")
cli.add_command(rationalize_time_partitions_cli, "rationalize_time_partitions")
cli.add_command(des_view_overlap_cli, "des_view_overlap")
cli.add_command(populate_daily_cli, "populate_daily")
cli.add_command(populate_core_series_cli, "populate_core_series")
cli.add_command(spot_check_cli, "spot_check")
cli.add_command(process_elev_cli, "process_elev")
cli.add_command(process_ccfb_gate_height_cli, "process_ccfb_gate_height")
cli.add_command(process_ccfb_waterlevel_cli, "process_ccfb_waterlevel")
cli.add_command(process_yolo_cli, "process_yolo")
cli.add_command(process_vns_sjl_cli, "process_vns_sjl")
cli.add_command(process_flow_cli, "process_flow")


if __name__ == "__main__":
    cli()
