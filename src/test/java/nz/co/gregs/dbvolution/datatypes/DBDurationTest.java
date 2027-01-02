/*
 * Copyright 2015 gregory.graham.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package nz.co.gregs.dbvolution.datatypes;

import java.sql.SQLException;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.Date;
import java.util.List;
import nz.co.gregs.dbvolution.DBQuery;
import nz.co.gregs.dbvolution.DBQueryRow;
import nz.co.gregs.dbvolution.DBRow;
import nz.co.gregs.dbvolution.DBTable;
import nz.co.gregs.dbvolution.annotations.DBAutoIncrement;
import nz.co.gregs.dbvolution.annotations.DBColumn;
import nz.co.gregs.dbvolution.annotations.DBPrimaryKey;
import nz.co.gregs.dbvolution.columns.DateColumn;
import nz.co.gregs.dbvolution.example.Marque;
import nz.co.gregs.dbvolution.expressions.DateExpression;
import nz.co.gregs.dbvolution.generic.AbstractTest;
import org.junit.Test;
import static org.hamcrest.Matchers.*;
import static org.hamcrest.MatcherAssert.assertThat;

/**
 *
 * @author Gregory Graham
 */
public class DBDurationTest extends AbstractTest {
	
	public static LocalDateTime march23rd2013LocalDateTime = LocalDateTime.of(2013, 2, 23, 12, 34, 56);
	public static LocalDateTime april2nd2011LocalDateTime = LocalDateTime.of(2011, 3, 2, 1, 2, 3);

	public DBDurationTest(Object testIterationName, Object db) {
		super(testIterationName, db);
	}

	@Test
	public void basicTest() throws SQLException {
		final DurationTable durationTable = new DurationTable();
		database.preventDroppingOfTables(false);
		database.dropTableNoExceptions(durationTable);
		database.createTable(durationTable);
		final Duration testDuration = Duration.ofSeconds(2).plusMinutes(3).plusHours(4).plusSeconds(5);
		durationTable.durationCol.setValue(testDuration);
		database.insert(durationTable);
		DBTable<DurationTable> tab = database.getDBTable(new DurationTable()).setBlankQueryAllowed(true);
		List<DurationTable> allRows = tab.getAllRows();

		assertThat(allRows.size(), is(1));

		assertThat(allRows.get(0).durationCol.durationValue().toString(), is(testDuration.toString()));
	}

	public static class MarqueWithDurationExprCol extends Marque {

		private static final long serialVersionUID = 1L;

		@DBColumn
		DBString interval = new DBString(this.column(this.creationDate).getDurationFrom(april2nd2011).stringResult());

		@DBColumn
		DBNumber yearPart = new DBNumber(this.column(this.creationDate).getDurationFrom(april2nd2011).getHours());

		@DBColumn
		DBNumber monthpart = new DBNumber(this.column(this.creationDate).getDurationFrom(april2nd2011).getMinutes());

		@DBColumn
		DBNumber daypart = new DBNumber(this.column(this.creationDate).getDurationFrom(april2nd2011).getSeconds());

		@DBColumn
		DBDate creationDatePlus1Year = new DBDate(this.column(this.creationDate).minus(Duration.ofHours(1)));
	}

	@Test
	public void testDateExpressionProducingDurations() throws SQLException {
		MarqueWithDurationExprCol marq;
		marq = new MarqueWithDurationExprCol();
		DBQuery query = database.getDBQuery(marq).setBlankQueryAllowed(true);
		List<DBQueryRow> allRows = query.getAllRows();

		final Duration oneHour = Duration.ofHours(1);
		query.addCondition(marq.column(marq.creationDate).getDurationFrom(april2nd2011).isGreaterThan(oneHour));
		allRows = query.getAllRows();

		assertThat(allRows.size(), is(18));

		query = database.getDBQuery(marq);
		query.addCondition(marq.column(marq.creationDate).minus(oneHour).isLessThan(april2nd2011));
		query.addCondition(marq.column(marq.creationDate).getDurationFrom(april2nd2011).isLessThan(oneHour));
		allRows = query.getAllRows();

		assertThat(allRows.size(), is(3));
	}

	@Test
	public void testGreaterThanOrEqual() throws SQLException {
		MarqueWithDurationExprCol marq;
		marq = new MarqueWithDurationExprCol();
		DBQuery query = database.getDBQuery(marq).setBlankQueryAllowed(true);
		List<DBQueryRow> allRows = query.getAllRows();

		assertThat(allRows.size(), is(22));

		final Duration oneYear = Duration.ofHours(1);
		query.addCondition(marq.column(marq.creationDate).getDurationFrom(april2nd2011).isGreaterThanOrEqual(oneYear));
		allRows = query.getAllRows();

		assertThat(allRows.size(), is(18));

		query = database.getDBQuery(marq);
		query.addCondition(marq.column(marq.creationDate).getDurationFrom(april2nd2011).isLessThanOrEqual(oneYear));
		allRows = query.getAllRows();

		if (allRows.size() != 3) {
			allRows.stream().forEachOrdered(r -> System.out.println("" + r));
			allRows.stream().forEachOrdered(r -> System.out.println("2011-04-02 within 1Y: " + marq.creationDate.getValue()));
		}

		assertThat(allRows.size(), is(3));
	}

	@Test
	public void testDurationIs() throws SQLException {
		MarqueWithDurationExprCol marq;
		marq = new MarqueWithDurationExprCol();
		DBQuery query = database.getDBQuery(marq).setBlankQueryAllowed(true);
		List<DBQueryRow> allRows = query.getAllRows();

		final Duration zero = Duration.ZERO;
		query.addCondition(marq.column(marq.creationDate).getDurationFrom(april2nd2011).is(zero));
		allRows = query.getAllRows();

		if (allRows.size() != 3) {
			allRows.stream().forEachOrdered(r -> System.out.println("" + r));
			allRows.stream().forEachOrdered(r -> System.out.println("2011-04-02: " + marq.creationDate.getValue()));
		}

		assertThat(allRows.size(), is(3));

		query = database.getDBQuery(marq);
		query.addCondition(marq.column(marq.creationDate).getDurationFrom(april2nd2011).isNot(zero));
		allRows = query.getAllRows();

		assertThat(allRows.size(), is(18));

		query = database.getDBQuery(marq);
		query.addCondition(marq.column(marq.creationDate).getDurationFrom(april2nd2011).isNull());
		allRows = query.getAllRows();

		if (allRows.size() != 1) {
			query.setPrintSQLBeforeExecution(true);
			allRows = query.getAllRows();
			allRows.stream().forEachOrdered(r -> System.out.println("" + r));
			allRows.stream().forEachOrdered(r -> System.out.println("CREATION DATE SHOULD BE NULL: " + "'" + r.get(marq).creationDate.getValue()));
		}

		assertThat(allRows.size(), is(1));
	}

	@Test
	public void testDurationIsWithOracleCompatibility() throws SQLException {
		MarqueWithDurationExprCol marq;
		marq = new MarqueWithDurationExprCol();
		DBQuery query = database.getDBQuery(marq).setBlankQueryAllowed(true).setReturnEmptyStringForNullString(true);
		List<DBQueryRow> allRows = query.getAllRows();

		final Duration zero = Duration.ZERO;
		query.addCondition(marq.column(marq.creationDate).getDurationFrom(april2nd2011).is(zero));
		allRows = query.getAllRows();

		if (allRows.size() != 3) {
			allRows.stream().forEachOrdered(r -> System.out.println("" + r));
			allRows.stream().forEachOrdered(r -> System.out.println("2011-04-02: " + marq.creationDate.getValue()));
		}

		assertThat(allRows.size(), is(3));

		query = database.getDBQuery(marq);
		query.addCondition(marq.column(marq.creationDate).getDurationFrom(april2nd2011).isNot(zero));
		allRows = query.getAllRows();

		assertThat(allRows.size(), is(18));

		query = database.getDBQuery(marq);
		query.addCondition(marq.column(marq.creationDate).getDurationFrom(april2nd2011).isNull());
		allRows = query.getAllRows();

		if (allRows.size() != 1) {
			query.setPrintSQLBeforeExecution(true);
			allRows = query.getAllRows();
			allRows.stream().forEachOrdered(r -> System.out.println("" + r));
			allRows.stream().forEachOrdered(r -> System.out.println("CREATION DATE SHOULD BE NULL: " + "'" + r.get(marq).creationDate.getValue()));
		}

		assertThat(allRows.size(), is(1));
	}

	@Test
	public void testGreaterThanOrEqualWithFallback() throws SQLException {
		MarqueWithDurationExprCol marq;
		marq = new MarqueWithDurationExprCol();
		DBQuery query = database.getDBQuery(marq).setBlankQueryAllowed(true);
		List<DBQueryRow> allRows = query.getAllRows();

		final Duration oneYear = Duration.ofHours(1);
		query.addCondition(marq.column(marq.creationDate).getDurationFrom(april2nd2011).isGreaterThan(oneYear, marq.column(marq.name).isGreaterThan("T")));
		allRows = query.getAllRows();

		assertThat(allRows.size(), is(18));

		query = database.getDBQuery(marq);
		query.addCondition(marq.column(marq.creationDate).getDurationFrom(april2nd2011).isLessThan(oneYear, marq.column(marq.name).isGreaterThan("T")));
		allRows = query.getAllRows();

		if (allRows.size() != 3) {
			allRows.stream().forEachOrdered(r -> System.out.println("" + r));
		}

		assertThat(allRows.size(), is(3));
	}

	@Test
	public void testOverlapsWithMinus() throws SQLException {
		Marque marq = new Marque();
		marq.creationDate.excludedValues((Date) null);
		DBQuery query = database.getDBQuery(marq);
		final DateColumn creationDateCol = marq.column(marq.creationDate);
		final DateExpression creationDateMinus5Seconds = creationDateCol.minus(Duration.ofSeconds(5));
		final DateExpression march23rd2013Minus5Minutes = DateExpression.value(march23rd2013).minus(Duration.ofMinutes(5));
		final DateExpression march23rd2013minus2Seconds = DateExpression.value(march23rd2013).minus(Duration.ofSeconds(2));
		query.addCondition(DateExpression.overlaps(
				creationDateCol, creationDateMinus5Seconds,
				march23rd2013Minus5Minutes, march23rd2013minus2Seconds)
		);
		List<DBQueryRow> allRows = query.getAllRows();

		assertThat(allRows.size(), is(18));
	}

	@Test
	public void testOverlapsWithPlus() throws SQLException {
		Marque marq = new Marque();
		marq.creationDate.excludedValues((Date) null);
		DBQuery query = database.getDBQuery(marq);
		final DateColumn creationDateCol = marq.column(marq.creationDate);
		final DateExpression creationDatePlus5Seconds = creationDateCol.plus(Duration.ofSeconds(5));
		final DateExpression march23rd2013Plus5Minutes = DateExpression.value(march23rd2013).plus(Duration.ofMinutes(5));
		final DateExpression march23rd2013plus2Seconds = DateExpression.value(march23rd2013).plus(Duration.ofSeconds(2));
		query.addCondition(DateExpression.overlaps(
				creationDateCol, creationDatePlus5Seconds,
				march23rd2013Plus5Minutes, march23rd2013plus2Seconds)
		);
		List<DBQueryRow> allRows = query.getAllRows();

		assertThat(allRows.size(), is(18));
	}

	public static class DurationHours extends Marque {

		private static final long serialVersionUID = 1L;

		@DBColumn
		DBString intervalString = new DBString(this.column(this.creationDate).getDurationFrom(march23rd2013).stringResult());

		@DBColumn
		DBNumber numberOfHours = new DBNumber(this.column(this.creationDate).getDurationFrom(march23rd2013).getHours());
	}

	public static class DurationSeconds extends Marque {

		private static final long serialVersionUID = 1L;

		@DBColumn
		DBString intervalString = new DBString(this.column(this.creationDate).getDurationFrom(march23rd2013).stringResult());

		@DBColumn
		DBNumber numberOfSeconds = new DBNumber(this.column(this.creationDate).getDurationFrom(march23rd2013).getSeconds());
	}

	public static class DurationMinutes extends Marque {

		private static final long serialVersionUID = 1L;

		@DBColumn
		DBString intervalString = new DBString(this.column(this.creationDate).getDurationFrom(march23rd2013).stringResult());

		@DBColumn
		DBNumber numberOfMinutes = new DBNumber(this.column(this.creationDate).getDurationFrom(march23rd2013).getMinutes());
	}

	@Test
	public void testGetHours() throws SQLException {
		DurationHours marq = new DurationHours();
		DBQuery query = database.getDBQuery(marq);

		query.addCondition(
				marq.column(marq.creationDate).getDurationFrom(march23rd2013).getHours().is(-2)
		);
		List<DBQueryRow> allRows = query.getAllRows();

		assertThat(allRows.size(), is(3));
	}

	@Test
	public void testGetMinutes() throws SQLException {
		DurationMinutes marq = new DurationMinutes();
		DBQuery query = database.getDBQuery(marq);

		query.addCondition(
				marq.column(marq.creationDate).getDurationFrom(march23rd2013).getMinutes().is(1)
		);
		List<DBQueryRow> allRows = query.getAllRows();

		assertThat(allRows.size(), is(3));
	}

	@Test
	public void testGetSeconds() throws SQLException {
		DurationSeconds marq = new DurationSeconds();
		DBQuery query = database.getDBQuery(marq);

		query.addCondition(marq.column(marq.creationDate).getDurationFrom(march23rd2013).getSeconds().is(-21)
		);
		List<DBQueryRow> allRows = query.getAllRows();

		assertThat(allRows.size(), is(3));
	}


	@Test
	public void testNegativeSeconds() throws SQLException {
		final DurationTable durationTable = new DurationTable();
		database.preventDroppingOfTables(false);
		database.dropTableNoExceptions(durationTable);
		database.createTable(durationTable);
		final Duration testDuration = Duration.ofSeconds(-2);
		durationTable.durationCol.setValue(testDuration);
		database.insert(durationTable);
		DBTable<DurationTable> tab = database.getDBTable(new DurationTable()).setBlankQueryAllowed(true);
		List<DurationTable> allRows = tab.getAllRows();

		assertThat(allRows.size(), is(1));

		assertThat(allRows.get(0).durationCol.durationValue().toString(), is(testDuration.toString()));
	}

	@Test
	public void testNegativeHours() throws SQLException {
		final DurationTable durationTable = new DurationTable();
		database.preventDroppingOfTables(false);
		database.dropTableNoExceptions(durationTable);
		database.createTable(durationTable);
		final Duration testDuration = Duration.ofHours(-2);
		durationTable.durationCol.setValue(testDuration);
		database.insert(durationTable);
		DBTable<DurationTable> tab = database.getDBTable(new DurationTable()).setBlankQueryAllowed(true);
		List<DurationTable> allRows = tab.getAllRows();

		assertThat(allRows.size(), is(1));

		assertThat(allRows.get(0).durationCol.durationValue().toString(), is(testDuration.toString()));
	}

	@Test
	public void testNegativeMinutes() throws SQLException {
		final DurationTable durationTable = new DurationTable();
		database.preventDroppingOfTables(false);
		database.dropTableNoExceptions(durationTable);
		database.createTable(durationTable);
		final Duration testDuration = Duration.ofMinutes(-2);
		durationTable.durationCol.setValue(testDuration);
		database.insert(durationTable);
		DBTable<DurationTable> tab = database.getDBTable(new DurationTable()).setBlankQueryAllowed(true);
		List<DurationTable> allRows = tab.getAllRows();
		
		assertThat(allRows.size(), is(1));

		assertThat(allRows.get(0).durationCol.durationValue().toString(), is(testDuration.toString()));
	}

	@Test
	public void testNegativeNanos() throws SQLException {
		final DurationTable durationTable = new DurationTable();
		database.preventDroppingOfTables(false);
		database.dropTableNoExceptions(durationTable);
		database.createTable(durationTable);
		// Postgres only supports microsecond precision so make sure it's thousands of nanos
		final Duration testDuration = Duration.ofNanos(-2*1000);
		durationTable.durationCol.setValue(testDuration);
		database.insert(durationTable);
		DBTable<DurationTable> tab = database.getDBTable(new DurationTable()).setBlankQueryAllowed(true);
		List<DurationTable> allRows = tab.getAllRows();

		assertThat(allRows.size(), is(1));

		assertThat(allRows.get(0).durationCol.durationValue().toString(), is(testDuration.toString()));
	}

	public static class DurationTable extends DBRow {

		private static final long serialVersionUID = 1L;

		@DBColumn
		@DBPrimaryKey
		@DBAutoIncrement
		DBInteger pkid = new DBInteger();

		@DBColumn
		DBDuration durationCol = new DBDuration();
	}
}
