/*
 * Copyright 2015 gregorygraham.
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
package nz.co.gregs.dbvolution.internal.sqlite;

import java.sql.SQLException;
import java.text.ParseException;
import java.time.LocalDateTime;
import java.time.format.DateTimeParseException;
import java.util.Date;
import java.util.logging.Level;
import java.util.logging.Logger;
import nz.co.gregs.dbvolution.databases.SQLiteDB;
import nz.co.gregs.dbvolution.databases.definitions.SQLiteDefinition;
import nz.co.gregs.dbvolution.exceptions.DBRuntimeException;
import nz.co.gregs.dbvolution.internal.datatypes.DateRepeatImpl;
import nz.co.gregs.dbvolution.internal.datatypes.DurationImpl;
import org.sqlite.Function;

/**
 *
 * <p style="color: #F90;">Support DBvolution at
 * <a href="http://patreon.com/dbvolution" target=new>Patreon</a></p>
 *
 * @author gregorygraham
 */
public class DurationFunctions {

	/**
	 *
	 */
	public final static String DURATION_GREATERTHANEQUALS_FUNCTION = "DBV_DURATION_GREATERTHANEQUALS";

	/**
	 *
	 */
	public final static String DURATION_MINUTE_PART_FUNCTION = "DBV_DURATION_MINUTE_PART";

	/**
	 *
	 */
	public final static String DURATION_YEAR_PART_FUNCTION = "DBV_DURATION_YEAR_PART";

	/**
	 *
	 */
	public final static String DURATION_CREATION_FUNCTION = "DBV_DURATION_CREATE";

	/**
	 *
	 */
	public final static String DURATION_DATEADDITION_FUNCTION = "DBV_DURATION_DATEADD";

	/**
	 *
	 */
	public final static String DURATION_DATESUBTRACTION_FUNCTION = "DBV_DURATION_DATEMINUS";

	/**
	 *
	 */
	public final static String DURATION_HOUR_PART_FUNCTION = "DBV_DURATION_HOUR_PART";

	/**
	 *
	 */
	public final static String DURATION_SECOND_PART_FUNCTION = "DBV_DURATION_SECOND_PART";

	/**
	 *
	 */
	public final static String DURATION_GREATERTHAN_FUNCTION = "DBV_DURATION_GREATERTHAN";

	/**
	 *
	 */
	public final static String DURATION_MONTH_PART_FUNCTION = "DBV_DURATION_MONTH_PART";

	/**
	 *
	 */
	public final static String DURATION_EQUALS_FUNCTION = "DBV_DURATION_EQUALS";

	/**
	 *
	 */
	public final static String DURATION_NOTEQUALS_FUNCTION = "DBV_DURATION_NOTEQUALS";

	/**
	 *
	 */
	public final static String DURATION_LESSTHANEQUALS_FUNCTION = "DBV_DURATION_LESSTHANEQUALS";

	/**
	 *
	 */
	public final static String DURATION_LESSTHAN_FUNCTION = "DBV_DURATION_LESSTHAN";

	private DurationFunctions() {
	}

	/**
	 *
	 * @param connection the database connection to add the functions to
	 * @throws SQLException database errors
	 */
	public static void addFunctions(java.sql.Connection connection) throws SQLException {
		Function.create(connection, DURATION_CREATION_FUNCTION, new DurationFunctions.Create());
		Function.create(connection, DURATION_EQUALS_FUNCTION, new DurationFunctions.Equals());
		Function.create(connection, DURATION_NOTEQUALS_FUNCTION, new DurationFunctions.NotEquals());
		Function.create(connection, DURATION_LESSTHAN_FUNCTION, new DurationFunctions.LessThan());
		Function.create(connection, DURATION_GREATERTHAN_FUNCTION, new DurationFunctions.GreaterThan());
		Function.create(connection, DURATION_LESSTHANEQUALS_FUNCTION, new DurationFunctions.LessThanOrEqual());
		Function.create(connection, DURATION_GREATERTHANEQUALS_FUNCTION, new DurationFunctions.GreaterThanOrEqual());
		Function.create(connection, DURATION_DATEADDITION_FUNCTION, new DurationFunctions.DateAddition());
		Function.create(connection, DURATION_DATESUBTRACTION_FUNCTION, new DurationFunctions.DateSubtraction());
		Function.create(connection, DURATION_HOUR_PART_FUNCTION, new DurationFunctions.GetHour());
		Function.create(connection, DURATION_MINUTE_PART_FUNCTION, new DurationFunctions.GetMinute());
		Function.create(connection, DURATION_SECOND_PART_FUNCTION, new DurationFunctions.GetSecond());
	}

	/**
	 *
	 * @param date
	 * <p style="color: #F90;">Support DBvolution at
	 * <a href="http://patreon.com/dbvolution" target=new>Patreon</a></p>
	 * @return the date as an SQLite SQL statement
	 * @throws ParseException parse exception
	 */
	public static String formatDateForGetString(Date date) throws ParseException {
		return (new SQLiteDefinition()).getDateTimeFormat().format(date);
	}


	/**
	 *
	 * @param date
	 * <p style="color: #F90;">Support DBvolution at
	 * <a href="http://patreon.com/dbvolution" target=new>Patreon</a></p>
	 * @return the date as an SQLite SQL statement
	 * @throws ParseException parse exception
	 */
	public static String formatLocalDateTimeForGetString(LocalDateTime date) throws ParseException {
		return date.format((new SQLiteDefinition()).getDateTimeFormatter());
	}

	/**
	 * The function used to create Duration values in the SQLite database
	 *
	 */
	public static class Create extends Function {

		@Override
		protected void xFunc() throws SQLException {
			try {
				SQLiteDefinition defn = new SQLiteDefinition();
				final String originalStr = value_text(0);
				final String compareToStr = value_text(1);
				if (originalStr == null || compareToStr == null) {
					result((String) null);
				} else {
					Date original = defn.parseDateFromGetString(originalStr);
					Date compareTo = defn.parseDateFromGetString(compareToStr);
					String intervalString = DateRepeatImpl.repeatFromTwoDates(original, compareTo);
					result(intervalString);
				}
			} catch (DateTimeParseException ex) {
				Logger.getLogger(SQLiteDB.class.getName()).log(Level.SEVERE, null, ex);
				throw new RuntimeException("Failed To Parse SQLite Date", ex);
			}
		}
	}

	/**
	 * Implements Duration arithmetic for SQLite
	 *
	 */
	public static class DateAddition extends Function {

		/**
		 * Implements Duration arithmetic for SQLite
		 */
		public DateAddition() {
		}

		@Override
		protected void xFunc() throws SQLException {
			try {
				SQLiteDefinition defn = new SQLiteDefinition();
				final String dateStr = value_text(0);
				final String intervalStr = value_text(1);
				if (dateStr == null || intervalStr == null || intervalStr.length() == 0 || dateStr.length() == 0) {
					result((String) null);
				} else {
					LocalDateTime date = defn.parseLocalDateTimeFromGetString(dateStr);
					LocalDateTime result = DurationImpl.addDateAndDurationString(date, intervalStr);
					result(DurationFunctions.formatLocalDateTimeForGetString(result));
				}
			} catch (ParseException ex) {
				Logger.getLogger(SQLiteDB.class.getName()).log(Level.SEVERE, null, ex);
				throw new DBRuntimeException("Failed To Parse SQLite Date", ex);
			}
		}

	}

	/**
	 * Implements Duration arithmetic for SQLite
	 *
	 */
	public static class DateSubtraction extends Function {

		/**
		 * Implements Duration arithmetic for SQLite
		 *
		 */
		public DateSubtraction() {
		}

		@Override
		protected void xFunc() throws SQLException {
			try {
				SQLiteDefinition defn = new SQLiteDefinition();
				final String dateStr = value_text(0);
				final String intervalStr = value_text(1);
				if (dateStr == null || intervalStr == null || dateStr.length() == 0 || intervalStr.length() == 0) {
					result((String) null);
				} else {
					LocalDateTime date = defn.parseLocalDateTimeFromGetString(dateStr);
					LocalDateTime result = DurationImpl.subtractDateAndDurationString(date, intervalStr);
					result(DurationFunctions.formatLocalDateTimeForGetString(result));
				}
			} catch (ParseException ex) {
				Logger.getLogger(SQLiteDB.class.getName()).log(Level.SEVERE, null, ex);
				throw new DBRuntimeException("Failed To Parse SQLIte Date", ex);
			}
		}

	}

	/**
	 * Implements Duration EQUALS for SQLite
	 *
	 */
	public static class Equals extends Function {

		@Override
		protected void xFunc() throws SQLException {
			final String originalStr = value_text(0);
			final String compareToStr = value_text(1);
			if (originalStr == null || compareToStr == null) {
				result((String) null);
			} else {
				int result = DurationImpl.compareDurationStrings(originalStr, compareToStr);
				result(result == 0 ? 1 : 0);
			}
		}

	}

	/**
	 * Implements Duration NOT EQUALS for SQLite
	 *
	 */
	public static class NotEquals extends Function {

		@Override
		protected void xFunc() throws SQLException {
			final String originalStr = value_text(0);
			final String compareToStr = value_text(1);
			if (originalStr == null || compareToStr == null) {
				result((String) null);
			} else {
				int result = DurationImpl.compareDurationStrings(originalStr, compareToStr);
				result(result == 0 ? 0 : 1);
			}
		}

	}

	/**
	 * Implements Duration GETHOUR for SQLite
	 *
	 */
	public static class GetHour extends Function {

		/**
		 * Implements Duration GETHOUR for SQLite
		 *
		 */
		public GetHour() {
		}

		@Override
		protected void xFunc() throws SQLException {
			final String intervalStr = value_text(0);
			if (intervalStr == null || intervalStr.length() == 0) {
				result((String) null);
			} else {
				int result = DurationImpl.getHourPart(intervalStr);
				result(result);
			}
		}

	}

	/**
	 * Implements Duration GETMINUTE for SQLite
	 *
	 */
	public static class GetMinute extends Function {

		/**
		 * Implements Duration GETMINUTE for SQLite
		 *
		 */
		public GetMinute() {
		}

		@Override
		protected void xFunc() throws SQLException {
			final String intervalStr = value_text(0);
			if (intervalStr == null || intervalStr.length() == 0) {
				result((String) null);
			} else {
				int result = DurationImpl.getMinutePart(intervalStr);
				result(result);
			}
		}

	}


	/**
	 * Implements Duration GETSECOND for SQLite
	 *
	 */
	public static class GetSecond extends Function {

		/**
		 * Implements Duration GETSECOND for SQLite
		 *
		 */
		public GetSecond() {
		}

		@Override
		protected void xFunc() throws SQLException {
			final String intervalStr = value_text(0);
			if (intervalStr == null || intervalStr.length() == 0) {
				result((String) null);
			} else {
				int result = DurationImpl.getSecondPart(intervalStr);
				result(result);
			}
		}

	}

	/**
	 * Implements Duration GREATERTHAN for SQLite
	 *
	 */
	public static class GreaterThan extends Function {

		/**
		 * Implements Duration GREATERTHAN for SQLite
		 *
		 */
		public GreaterThan() {
		}

		@Override
		protected void xFunc() throws SQLException {
			final String originalStr = value_text(0);
			final String compareToStr = value_text(1);
			if (originalStr == null || compareToStr == null || originalStr.length() == 0 || compareToStr.length() == 0) {
				result((String) null);
			} else {
				int result = DurationImpl.compareDurationStrings(originalStr, compareToStr);
				result(result == 1 ? 1 : 0);
			}
		}

	}

	/**
	 * Implements Duration GREATERTHANOREQUAL for SQLite
	 *
	 */
	public static class GreaterThanOrEqual extends Function {

		/**
		 * Implements Duration GREATERTHANOREQUAL for SQLite
		 *
		 */
		public GreaterThanOrEqual() {
		}

		@Override
		protected void xFunc() throws SQLException {
			final String originalStr = value_text(0);
			final String compareToStr = value_text(1);
			if (originalStr == null || compareToStr == null) {
				result((String) null);
			} else {
				int result = DurationImpl.compareDurationStrings(originalStr, compareToStr);
				result(result > -1 ? 1 : 0);
			}
		}

	}

	/**
	 * Implements Duration LESSTHAN for SQLite
	 *
	 */
	public static class LessThan extends Function {

		/**
		 * Implements Duration LESSTHAN for SQLite
		 *
		 */
		public LessThan() {
		}

		@Override
		protected void xFunc() throws SQLException {
			final String originalStr = value_text(0);
			final String compareToStr = value_text(1);
			if (originalStr == null || compareToStr == null) {
				result((String) null);
			} else {
				int result = DurationImpl.compareDurationStrings(originalStr, compareToStr);
				result(result == -1 ? 1 : 0);
			}
		}

	}

	/**
	 * Implements Duration LESSTHANOREQUAL for SQLite
	 *
	 */
	public static class LessThanOrEqual extends Function {

		/**
		 * Implements Duration LESSTHANOREQUAL for SQLite
		 *
		 */
		public LessThanOrEqual() {
		}

		@Override
		protected void xFunc() throws SQLException {
			final String originalStr = value_text(0);
			final String compareToStr = value_text(1);
			if (originalStr == null || compareToStr == null) {
				result((String) null);
			} else {
				int result = DurationImpl.compareDurationStrings(originalStr, compareToStr);
				result(result < 1 ? 1 : 0);
			}
		}

	}

}
