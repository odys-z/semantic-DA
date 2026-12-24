package io.odysz.semantic;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import io.odysz.common.Configs;
import io.odysz.semantic.DA.Connects;
import io.odysz.semantic.DASemantics.ShExtFilev2;
import io.odysz.semantic.util.DAHelper;
import io.odysz.semantics.IUser;
import io.odysz.semantics.SemanticObject;
import io.odysz.transact.sql.parts.ExtFilePaths;
import io.oz.syn.T_DA_PhotoMeta;

/**
 * Moving ext-files by updating the sub folders' fields, {@link ShExtFilev2}'s onUpdate(), with the root
 * configured as a volume, $VOLUME_Y (semantics-extpath-volume-y.xml): the file must stay in the volume.
 */
class ShExtFilev2Test {
	static final String conn = "test-extpath-volume";
	static final String volume_Y = "VOLUME_Y";
	static final byte[] content = "a photo".getBytes();

	@TempDir
	Path volume;

	String volume_old;

	DATranscxt st;
	T_DA_PhotoMeta phm;
	IUser usr;

	/** The photo's id, its uri is $VOLUME_Y/zsu.ua/ody/2022-10/[pid] tea.jpg */
	String pid;

	@BeforeEach
	void insertPhoto() throws Exception {
		volume_old = System.getProperty(volume_Y);
		System.setProperty(volume_Y, volume.toString());

		String root = new File(DASemantextTest.rtroot).getAbsolutePath();
		Configs.init(root);
		Connects.init(root);
		DATranscxt.configRoot(DASemantextTest.rtroot, ".");

		st  = new DATranscxt(conn);
		phm = new T_DA_PhotoMeta(conn);
		usr = DATranscxt.dummyUser();

		pid = ((SemanticObject) st.insert(phm.tbl, usr)
			.nv(phm.org, "zsu.ua")
			.nv(phm.shareby, "ody")
			.nv(phm.folder, "2022-10")
			.nv(phm.resname, "tea.jpg")
			.nv(phm.uri, Base64.getEncoder().encodeToString(content))
			.ins(st.instancontxt(conn, usr)))
			.resulve(phm.tbl, phm.pk, -1);

		assertPhoto("zsu.ua/ody/2022-10/" + pid + " tea.jpg");
	}

	@AfterEach
	void deletePhoto() throws Exception {
		try {
			st.delete(phm.tbl, usr).whereEq(phm.pk, pid).d(st.instancontxt(conn, usr));
		} finally {
			if (volume_old == null)
				System.clearProperty(volume_Y);
			else
				System.setProperty(volume_Y, volume_old);
		}
	}

	@Test
	void moveFolder() throws Exception {
		st.update(phm.tbl, usr)
			.nv(phm.org, "zsu.ua")
			.nv(phm.shareby, "ody")
			.nv(phm.folder, "2022-11")
			.whereEq(phm.pk, pid)
			.u(st.instancontxt(conn, usr));

		assertPhoto("zsu.ua/ody/2022-11/" + pid + " tea.jpg");
		assertFalse(Files.exists(volume.resolve("zsu.ua/ody/2022-10/" + pid + " tea.jpg")));
	}

	/**
	 * Only the record is renamed: the file and its uri are not touched, and the file is still found.
	 * (Changing the uri would also be logged as a change to be synchronized.)
	 */
	@SuppressWarnings("deprecation")
	@Test
	void rename() throws Exception {
		st.update(phm.tbl, usr)
			.nv(phm.resname, "coffee.jpg")
			.whereEq(phm.pk, pid)
			.u(st.instancontxt(conn, usr));

		assertEquals("coffee.jpg", DAHelper.getValstr(st, conn, phm, phm.resname, phm.pk, pid));
		assertPhoto("zsu.ua/ody/2022-10/" + pid + " tea.jpg");

		String uri = DAHelper.getValstr(st, conn, phm, phm.uri, phm.pk, pid);
		File tea = volume.resolve("zsu.ua/ody/2022-10/" + pid + " tea.jpg").toFile();
		assertEquals(tea, new File(ExtFilePaths.decodeUriPath(uri)));

		// deprecated, the same path
		assertEquals(tea, new File(ShExtFilev2.resolvUri(uri)));
		assertEquals(tea, new File(ShExtFilev2.resolvUri(conn, pid, uri, "coffee.jpg", phm)));
	}

	/** Moved and the record renamed: only the folder in the uri is changed, the file's name is not. */
	@Test
	void moveAndRename() throws Exception {
		st.update(phm.tbl, usr)
			.nv(phm.org, "zsu.ua")
			.nv(phm.shareby, "alice")
			.nv(phm.folder, "2022-10")
			.nv(phm.resname, "coffee.jpg")
			.whereEq(phm.pk, pid)
			.u(st.instancontxt(conn, usr));

		assertEquals("coffee.jpg", DAHelper.getValstr(st, conn, phm, phm.resname, phm.pk, pid));
		assertPhoto("zsu.ua/alice/2022-10/" + pid + " tea.jpg");
	}

	/** Renamed, with all the folders' fields given but not changed, e.g. a whole record is saved: the uri is untouched. */
	@Test
	void renameInSameFolder() throws Exception {
		st.update(phm.tbl, usr)
			.nv(phm.org, "zsu.ua")
			.nv(phm.shareby, "ody")
			.nv(phm.folder, "2022-10")
			.nv(phm.resname, "coffee.jpg")
			.whereEq(phm.pk, pid)
			.u(st.instancontxt(conn, usr));

		assertEquals("coffee.jpg", DAHelper.getValstr(st, conn, phm, phm.resname, phm.pk, pid));
		assertPhoto("zsu.ua/ody/2022-10/" + pid + " tea.jpg");
	}

	/** Updated with the same values: the file is kept where it is, with the same name. */
	@Test
	void sameFolder() throws Exception {
		st.update(phm.tbl, usr)
			.nv(phm.org, "zsu.ua")
			.nv(phm.shareby, "ody")
			.nv(phm.folder, "2022-10")
			.whereEq(phm.pk, pid)
			.u(st.instancontxt(conn, usr));

		assertPhoto("zsu.ua/ody/2022-10/" + pid + " tea.jpg");
	}

	/** The record's uri is in the volume, and the file is there. */
	void assertPhoto(String path) throws Exception {
		assertEquals("$VOLUME_Y/" + path,
				DAHelper.getValstr(st, conn, phm, phm.uri, phm.pk, pid));
		assertTrue(Files.exists(volume.resolve(path)), path);
		assertArrayEquals(content, Files.readAllBytes(volume.resolve(path)));
	}
}
